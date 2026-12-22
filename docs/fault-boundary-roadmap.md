# 資源邊界與故障注入的共同驗收

目標是在算子剛好切換執行策略時，驗證它能否給出完整答案，或在正確的位置報錯並歸還資源。例如 GROUP BY 的第五個不同鍵才觸發強制 spill 時，同一個建檔故障應讓四鍵查詢成功、五鍵查詢失敗。若兩者均成功，可能根本沒有走到故障點。

## 0 · 已提供的黑箱基準

[Harness](../scripts/fault_boundary_harness.py) 與 [判定器測試](../scripts/test_fault_boundary_harness.py) 使用 Unix、Python 3.9+ 標準庫與一般 logq binary。從 repo 根目錄執行。

```sh
cargo build --locked --all-features --bin logq
python3 -m unittest discover -s scripts -p 'test_fault_boundary_harness.py'
python3 scripts/fault_boundary_harness.py target/debug/logq --seed 42 --rounds 3
python3 scripts/fault_boundary_harness.py target/debug/logq --seed 137 --rounds 10
python3 scripts/fault_boundary_harness.py target/debug/logq --operator group --rounds 1
```

每組固定 SQL、資料、單執行緒和記憶體預算，依序跑四個獨立 subprocess。清除子程序繼承的 LOGQ_*，輸入和 scratch 位於專用暫存目錄。每次上限 15 秒。

| 階段 | 手段 | 需要 spill 時 |
|---|---|---|
| before | 正常暫存目錄 | 與輸入直接算出的 NDJSON 逐 byte 相符 |
| blocked | 僅子程序的 TMPDIR 指向普通檔 | 建檔 ENOTDIR，退出 1 |
| capped | 子程序忽略 SIGXFSZ，RLIMIT_FSIZE 設為 8 bytes 後 exec logq | 建檔後寫入 EFBIG，退出 1 |
| after | 新程序、正常暫存目錄 | 與 before 完全一致 |

不需要 spill 時，兩個故障設定也須與正常結果一致。8 bytes 對應目前 frame header 長度，測試辨識寫入失敗，不能據此推論每個算子的精確 syscall。沒有填滿磁碟，也沒有修改父程序限制。錯誤須符合類別、系統錯誤碼、退出碼和輸出前綴。panic、signal、timeout 或殘留可見檔案都失敗。退出 0 全過，1 測試失敗，2 參數或平台不符。

### 兩種互補的邊界

- **強制列數**。每輪隨機取 T ∈ [3,16]，以不同且順序打散的整數鍵測 T−1、T、T+1，預算 256 KiB。LOGQ_SORT_RUN_ROWS 在 T 觸發。LOGQ_SPILL_{GROUP,DISTINCT,JOIN,SETOP}_ROWS 在此 fixture 的 T+1 觸發。B 替換 A 的第一個鍵，JOIN、EXCEPT 都有非空且可獨立推導的答案。
- **實際預算**。每次呼叫另跑一次 8,000 個不同鍵，移除強制 hook，測 131071、131072、131073 bytes。128 KiB 是 MIN_HASH_SPILL_BUDGET。此版本在前一格 GROUP、JOIN、EXCEPT 回報預算不足且無輸出。DISTINCT 已輸出非空、完整列組成的嚴格前綴，四次須相同。排序三格都會嘗試寫暫存檔。這些是固定工作負載的回歸觀察，不能推廣為各平台或所有 SQL 的語意保證。

實測 b767693，數字為子程序次數，預期錯誤被正確辨識才算通過。

| seed / rounds | 正常 | 建檔失敗 | 寫入失敗 | 預算不足無輸出 | 預算不足有前綴 | 通過 |
|---|---:|---:|---:|---:|---:|---:|
| 42 / 3 | 166 | 29 | 29 | 12 | 4 | 240/240 |
| 137 / 10 | 502 | 71 | 71 | 12 | 4 | 660/660 |

用同 seed、--operator 和失敗 index + 1 輪重跑。index=bytes 每次都跑。匿名檔可能已 unlink 但仍被 Arc 持有，程序退出也會替它釋放資源。黑箱無法證明同一程序內沒有洩漏，以下為 Opus 要補的部分。

## 1 · 每次查詢獨立的故障控制（本輪）

從 src/app/reservation_tests.rs 的 11 種查詢及 complete、abandoned、failed 結尾出發。沿用 MemoryTracker 與真實 stream。參考 examples/optimizer_rules.rs 的工具隔離方式。先寫測試再實作，正常 binary 不接受故障指令。避免全域計數、跨測試環境變數及只在主執行緒有效的 thread-local。

- 在 src/execution/spill/io.rs 的 SpillFile::create、append_frame、segment copy、讀取 header/payload 的實際 I/O 邊界記錄事件。涵蓋建立、寫入、讀取。讀寫失敗要有具體分類和位置。另測短讀寫、一次 Interrupted 後重試、零進展及截斷。對 Unix 使用標準庫完成的 read_exact_at/write_all_at，注入層級必須能驗到真正的重試契約，不能在已完成的高層呼叫外假裝部分成功。
- 在 src/execution/memory.rs 的 add/replace 真正增加 charge 的路徑模擬一次拒絕。保持原 charge 不變，釋放與縮小不能被拒。分開測可退回 spill、可等待並恢復、必須報預算不足的路徑。禁止把任何 Err 都算成功。
- 先無故障跑一次取得事件序列。以 operator、事件種類、該類第 N 次、可選 partition/run 定位一次性故障。小型單執行緒案例枚舉每一個可達位置，較大案例抽首、中、末和邊界。第 N+1 次不可達作負向控制。應命中未命中、重複命中、無對照都要失敗。並行案例使用可重現的邏輯位置，避免依賴跨 worker 的全域先後。

## 2 · 讓生成器跨過真實邊界（本輪）

新增 scripts/fault_boundary_fuzz.py 和測試專用 Rust runner。由 seed + index 生成 SQL、資料、預算、worker 數、注入事件與結尾。每組一次只變動一個邊界值，無故障與注入使用相同資料。沿用第 0 節五類算子，另測一個 parallel streaming sink。含重複鍵、偏斜、寬字串、空輸入及多個 sort runs。限制 JOIN 輸出大小。

| 邊界 | 如何選點 | 至少一項執行證據 |
|---|---|---|
| hash spill | MIN_HASH_SPILL_BUDGET ±1 byte 及等值 | 實際建立分割檔、拒絕或回退事件 |
| reservation | 已使用量加本次請求量，測差 1、剛好、多 1 | 接受、拒絕與失敗前後 charge |
| sort | run rows 與 fan-in 的前後一格和等值 | run 數、merge pass 數與寫讀位置 |
| parallel scan | MIN_CHUNKED_STREAM_BUDGET 與 budgeted_workers 的實際切點 | 真的採用的 sink、worker 啟動和結束數 |

從 Rust 常數或量測取得切點。不要假設預算越高所有計畫都單調變化。以足夠大的檔案或既有測試 hook 控制其他前提。若兩側策略未變，列為未覆蓋並調整 fixture。每種邊界至少提供一個跨越證據及一個不應觸發故障的對照。

## 3 · 清理、重播和驗收（本輪）

- 每個 case 在同一個 runner 內依序正常執行、注入、清除故障再跑。逐次 drop stream、等待 worker 結束，在程序仍存活時驗證 MemoryTracker.used() 歸零、匿名檔最後一個 handle 已釋放、worker 全數退出、無未完成等待。避免監測器本身持有強引用。驗證提早停止與部分輸出後出錯。程序外 watchdog 負責超時，超時不得列為正常回收。
- 以獨立答案檢查無故障與可恢復結果。不可恢復錯誤須核對種類和可見前綴，禁止靜默截斷。阻塞式與串流算子分開定義。若可見列數因批次而變，先寫清允許的範圍和原因。不要將 soft budget 當成 RSS 上限。
- 受控負向測試須抓到漏命中、吞掉 I/O 錯誤、錯誤前綴、未釋放 charge、殘留 handle、worker 未結束和 timeout。採測試替身或隔離程序，避免真實耗盡磁碟、記憶體或留下卡死的執行緒。
- 參考 scripts/optimizer_error_fuzz.py。保存版本、commit、seed/index、SQL、原始資料、設定、事件指紋、命中數、前後結果、資源快照與 stderr。重播只允許命令列提供的 runner 與白名單操作。縮減資料、預算或事件序號時要重新定位並保留同一算子、邊界兩側、故障種類和失敗原因。原始與最小反例都保留。
- 交付兩組 seed 各 100 個生成案例，列出實際查詢次數、各故障命中與未命中對照、資源清理結果、跨界證據與耗時。每組都要涵蓋五類算子、四類邊界與 create/write/read/reservation 四類注入。另用固定小集合跑全部可達序號。PR 先量測小矩陣，較大規模及長時間 soak 留待後續。

建議介面如下，這是待交付的工具。正常通過時不會有 first.json，重播應使用受控變異產生的反例。

```sh
python3 scripts/fault_boundary_fuzz.py --runner "$runner" --seed 42 --cases 100 --out target/fault42 --shrink
python3 scripts/fault_boundary_fuzz.py --runner "$runner" --seed 137 --cases 100 --out target/fault137
python3 scripts/fault_boundary_fuzz.py --runner "$runner" --seed 42 --index 17
python3 scripts/fault_boundary_fuzz.py --runner "$runner" --replay target/fault-mutant/first.json
```

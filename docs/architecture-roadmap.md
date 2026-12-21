# logq 重複修復分析與架構重構路線

**優先處理查詢區塊內的欄位綁定。** 第二個獨立項目是平行掃描在記憶體不足時如何繼續讀取。集合運算先維持現有架構，作為前兩項重構的驗收邊界。這些判斷來自已修復的案例，沒有證據顯示下列舊錯誤目前仍能重現。

[交接給 Opus 5.5](opus-5.5-prompt.md) · [執行器](../scripts/architecture_harness.py) · [新增的跨子句測試](../tests/architecture_contracts.rs)

## 證據與限制

歷史固定在 `2f3555b`。851 筆提交中有 830 筆非合併提交，98 筆標題以 fix 加左括號、冒號或空白開頭，忽略大小寫。人工核對相關提交、測試與目前實作。執行基線則包含工作樹原有的 90 個未提交檔案，涵蓋 planner、stdin、spill、join 和測試。換到乾淨的 HEAD 要重新跑基線。

| 區域 | 98 筆中曾改動指定路徑的提交數 | 代表性修復，依時間排列 |
| --- | ---: | --- |
| 欄位綁定 | 13 | `b8ba06b` 複合別名 → `ff10b47` HAVING 與 DISTINCT → `a10f165` ORDER BY 讀分組鍵 → `8251fb2` HAVING 解析 → `0e92ef2` DISTINCT 排序 → `702b36f` 分組欄位命名 |
| 掃描與記憶體 | 14 | `bf955a1` 預留與背壓 → `f13587a` worker 數影響成敗 → `60d777b` 下一批無法交付 → `ba423ce` 喚醒錯誤 worker → `34a1918` 上游持有預算時無法讀取 |
| 集合運算執行器 | 3 | 跨舊路徑另追到 `1eae8d2` 位置對齊、`5239ddc` 異質 UNION 排序 panic，最後到 `2f3555b` 引入共用決策 |

數字只量到檔案改動。一筆提交可能修多個問題，改名、早期單檔實作、未標 fix 的修復會漏算，維護性修改也可能被納入。三列可以重疊。以下指令可重算各列，另用 `git show <hash>` 檢查個案。

```sh
for paths in 'src/logical/having.rs src/logical/having src/logical/order_by.rs src/logical/expr_match.rs src/logical/parser/binder.rs src/logical/parser/group_by.rs src/logical/parser/post_select.rs' \
             'src/execution/pipeline/streaming_sink.rs src/execution/pipeline/chunked.rs src/execution/memory.rs' \
             'src/execution/batch_setop.rs src/execution/stream/setop.rs src/execution/setop_schema.rs'
do
  printf '%s\n' "$paths" | xargs git log 2f3555b --no-merges --format=%s -- | grep -Eic '^fix[( :]'
done
```

## 0 · 先固定行為

在專案根目錄執行。需要 POSIX、Python 3.9+ 與 Rust 工具鏈。預設每次 Cargo 呼叫上限 300 秒，包含編譯，冷建置可加 `--timeout 900`。逾時會結束該程序群組，不能直接判定死鎖。測試改名、忽略、沒有執行或失敗都會使指令失敗。新增測試請同步登錄到 SUITES。

```sh
python3 scripts/architecture_harness.py
python3 scripts/architecture_harness.py --suite binding
python3 scripts/architecture_harness.py --suite progress --repeat 5
python3 scripts/architecture_harness.py --suite alignment
```

| 套件 | 測試數 | 防止的退化 |
| --- | ---: | --- |
| binding | 13 | 同名、序號、隱藏欄、錯誤作用域、巢狀查詢、volatile 運算 |
| progress | 8 | 預算吃緊時卡住、輸出前綴和首錯順序改變、開啟中的 stdin 等待 EOF、重讀 stdin |
| alignment | 10 | 位置覆蓋、私有欄位外洩、異質排序、延遲錯誤、EXCEPT 去重與 spill |

兩個新測試以固定預期 JSON 檢查 5 種 SQL 寫法 × 3 種輸入設定，忽略尾端空白。小檔指定四執行緒不保證啟動平行計畫，多次讀取 stdin 也可能走 spool。平行路徑另由 pipeline_execution 的大型資料和強制 ChunkedStream 計畫檢查涵蓋。這組短測試無法證明所有排程都安全。

## 1 · 一個查詢區塊只決定一次欄位身分

**失敗機制。** `SELECT id AS x, count(*) AS id FROM it GROUP BY id HAVING id >= 3 ORDER BY id` 中，HAVING 要讀分組鍵，排序要讀輸出筆數。輸入 2、3、3、4 應先輸出 (4,1)，再輸出 (3,2)。兩處都用輸出會得到空集合，兩處都用輸入會顛倒順序。統一所有子句的查找優先序也會出錯。

**現況。** `logical/expr_match.rs` 已提供作用域與表達式比對，`order_by.rs` 有 ColumnIndex，`parser/setop.rs` 有 OutputLayout。剩餘風險是 `having/compound.rs` 的 column_of_preserving、`having/distinct_order.rs` 的 written_columns、`parser/post_select.rs` 的 build_output_columns 在不同改寫階段各自推導可見欄位。AST 改寫前的序號和改寫後的名字可能指向不同欄位。

1. 先列出上述三處實際需要的資料與時間點。用表格測試鎖住同名、重複投影、最後一個星號、限定路徑、無效 HAVING、volatile 表達式。明確區分能共用的欄位身分和各子句特有的可見性規則。
2. 先遷移靜態 SELECT 清單。以區塊內的原始位置辨識投影，記錄來源鍵或運算、顯示名、同名覆寫、隱藏用途與既有實體 slot 的映射。保留動態星號的未知部分。沿用現有型別能表達的資訊，避免另造一套 slot 編號。
3. 讓 DISTINCT 排序與最終投影先共用可見性計算，再接入 grouped ORDER BY 和 HAVING。只在需要時產生實體隱藏欄。測試建置可並跑新舊解析，比對來源位置、輸出與錯誤，遷移後移除舊推導。保留 clause-specific lookup 與不確定的動態路徑。
4. 驗收需能指出刪除的重複決策、唯一擁有者及保留的例外。跑 binding、alignment 和完整 `cargo test --locked --all-features --test planner_metamorphic`。若只能增加轉接層卻無法移除決策，縮小到單一可共用的投影規則。

## 2 · 把掃描等待條件做成可測的狀態轉移

**失敗機制。** 下游 join 持有預算等下一批，worker 等預算，framer 又等前一塊釋放。即使記憶體總帳正確，整條查詢也可能無法前進。另一種失敗是喚醒尚未輪到的 worker，該交付的 worker 仍在睡。

**現況。** `pipeline/streaming_sink.rs` 的 next_morsel 已把 receiver 鎖保留到進入視窗，reserve_with_backpressure 會區分 next_emit、已有排隊批次與預讀。`pipeline/chunked.rs` 的 ChunkCharge::grow 以 live 判斷能否等到釋放。兩者等待的資源和放行條件不同。

1. 先為這兩處各寫純決策測試，涵蓋取消、error_cutoff、預算低於與等於 MIN_HASH_SPILL_BUDGET、首批已排隊、後續預讀、最後一塊和已有多塊。用可控事件或 barrier 重播「後到先醒」「持有預算等輸入」「等待中取消」，避免依賴 sleep。
2. 分別抽出批次交付與原始區塊的判斷，明列允許、等待哪個事件、取消、回報錯誤。保留各自的鎖與 MemoryReservation。對每個等待點列出能解除等待的事件、通知者及取消路徑。檢查條件與進入等待之間不能遺失通知。
3. 僅在現有規則允許時放行必要的在途資料。不可用無界佇列、放寬預算、吞錯或一律單執行緒換取進度。驗收包含有界預讀、釋放後帳目回到起點、首錯前綴相同、開管 LIMIT 即時退出、progress 連跑五次。重跑只能補充決定性測試。

## 3 · 集合運算維持現有設計

`2f3555b` 已分離 plan_setop_alignment、combine_setop、finalize_slots，並以 `execution/setop_schema.rs` 共用 UniformSchemaTracker 與 probe。早期問題有一部分已由這次重構處理。保留靜態、推斷、動態 schema 的差異。只有找到 row、batch 或 spill 對相同輸入做出矛盾決策時才改這層。先縮成失敗測試，再把該決策移到既有共用模組。避免用預讀整個右側來判定 schema，以免 LIMIT 觀察到後續錯誤。

## 交付門檻

每階段獨立可回退，保留其他人的工作樹變更。先跑完整 harness，再依 CLAUDE.md 執行格式、Clippy、cargo test 與 all-features 測試。涉及 Lean 涵蓋的語意時依 docs/verification.md 驗證。效能敏感改動以同一資料與查詢比較前後，先核對輸出，再看耗時和記憶體。報告基線、已執行與跳過的檢查、未解差異。單一函式、輸出格式和個別 parser 錯誤暫無足夠證據支持併入上述重構。

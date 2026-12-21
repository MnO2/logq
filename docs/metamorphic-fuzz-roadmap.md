# logq 變形測試與隨機查詢 roadmap

**第一個交付目標是讓生成器自行發現分組鍵別名錯誤。** 同一個 planner 可能讓所有執行管線一起算錯。把同一個問題寫成兩句等價 SQL，依轉換規則對齊輸出，再用輸入資料獨立算答案，便能分辨兩句互相矛盾、兩句一起算錯，以及合法查詢遭拒。

## 0 · 可執行的驗收基準（已提供）

[黑箱 harness](../scripts/metamorphic_harness.py) 使用 Python 3.9+ 標準庫。每輪以 seed 和輪次生成小整數、巢狀欄位、重複列與輸入順序。七組固定 SQL 各跑原句與變體，分別用單執行緒檔案與強制 stdin row reader。每句獨立檢查 exit status、NDJSON、欄名順序、型別、值及列順序。每輪 28 次 CLI 呼叫。模式代表請求的設定，實際算子須另查 EXPLAIN。

```sh
cargo build --locked --all-features --bin logq
python3 scripts/metamorphic_harness.py target/debug/logq --seed 42 --rounds 3
python3 scripts/metamorphic_harness.py target/debug/logq --family permute --rounds 1
python3 -m unittest discover -s scripts -p 'test_metamorphic_harness.py'
```

| 家族 | 變換與獨立期望 | 9cafee0 通過 | 409269d 通過 |
|---|---|---:|---:|
| permute | 同一 id 的兩個別名換序，p 優先於 o.p 的隱含末名，r = id + 1 | 6/12 | 12/12 |
| duplicate | 新增同鍵別名 z，原別名 a 仍可被引用，多出的欄也要等於 id | 6/12 | 12/12 |
| qualified | 同上，分組鍵改用 it.id | 6/12 | 12/12 |
| explicit | 明寫 o.p AS p，r = o.p + 1，防止無條件讓輸出別名優先 | 12/12 | 12/12 |
| rename | 重新命名資料表別名及其引用 | 12/12 | 12/12 |
| path | 單表無歧義路徑加表名前綴 | 12/12 | 12/12 |
| keys | 交換兩個分組鍵，逐組檢查 id、o.p 及筆數 | 12/12 | 12/12 |

實測 seed 42、3 輪。修正前 66/84，修正後 84/84。18 次失敗來自同一類缺陷。另以 seed 137 跑修正後 10 輪，280/280。每組只列第一個失敗，總數包含全部失敗。以相同 seed、指定 family 和 index + 1 輪重跑。退出碼 0 表示全過，1 表示失敗，2 表示參數錯誤。

要驗證舊版，從 repo 根目錄在獨立暫存目錄建置，保留目前工作樹。若歷史已壓縮，記錄缺少的 revision，改以可控的錯誤輸出測試判定器。

```sh
old=$(mktemp -d)
git archive 9cafee0 | tar -x -C "$old"
(cd "$old" && cargo build --locked --all-features --bin logq)
python3 scripts/metamorphic_harness.py "$old/target/debug/logq" --seed 42 --rounds 3
```

## 1 · 隨機化 SQL 結構（本輪）

新增 `scripts/metamorphic_fuzz.py`。保留上面的 harness 作獨立驗收。參考 [DuckDB fuzzer](../scripts/duckdb_diff_fuzz.py) 的 CLI 設定與嚴格比對，避免複製整個檔案或強制安裝 DuckDB。維持 Python 3.9 相容。不要呼叫 harness 的 cases 或抄錄固定 SQL 當生成結果。

- 用小型結構化模型表示來源、欄位、分組鍵、投影、引用及排序。從模型渲染兩句 SQL。轉換必須附適用條件、欄位對應和可驗證的預期變化。只改指定的語法節點。
- 覆蓋五種關係及上表七種情境。按案例編號平衡抽樣，隨機化別名數量（1–3）、引用位置、欄位排列、鍵數、限定路徑與明確別名。加入同一 id 對應多個 o.p 的資料，讓漏分組可見。確保衝突兩端值不同。輸出名稱唯一，排序涵蓋所有分組鍵且能打破平手。
- 先限制在小整數、確定性、合法的具名投影。排除位置引用、星號、volatile、浮點聚合、無全序的 LIMIT。表別名改名須避免捕獲，限定名稱只用於單一無歧義來源。不可將 SELECT 同層引用推廣到 logq 未支援的情境。
- 先檢查各自欄名與順序，再按映射還原投影，逐列比較。新增別名須先驗證其值。另由原始資料分組及已知的名稱優先序算答案。兩側同錯、同時失敗也算失敗。不得以第一句或另一管線作唯一真值。
- 記錄每個家族的生成數、實跑數、不同 SQL 結構數、失敗分類與耗時。結構統計忽略常數和識別字拼法，保留引用關係與碰撞。無有效案例、缺少指定家族、超時、panic、錯誤退出及輸出解析失敗均須回傳非零。限制重抽次數。

## 2 · 重現、縮減與回歸（本輪）

先寫單元測試與模擬 CLI，再實作。下列為新工具要提供的介面，尚未實作。

```sh
python3 scripts/metamorphic_fuzz.py --binary target/debug/logq --seed 42 --cases 100 --modes file,row --out target/meta
python3 scripts/metamorphic_fuzz.py --binary target/debug/logq --seed 42 --index 17 --modes file,row
python3 scripts/metamorphic_fuzz.py --binary "$old/target/debug/logq" --seed 42 --cases 100 --modes file,row --out target/meta-old --shrink
python3 scripts/metamorphic_fuzz.py --binary target/debug/logq --replay target/meta-old/first.json
```

1. 一個 case 是一對 SQL。固定 seed + index 不受總數、其他案例失敗或模式順序影響。失敗檔包含格式版本、seed、index、relation、完整 JSONL、兩句 SQL、欄位對應、期望、模式、退出碼、stdout、stderr 和失敗分類。保留原始與縮減檔。重播直接使用檔內資料及 SQL，只允許命令列指定 binary 和白名單模式。禁止執行檔內命令。
2. 以有上限的嘗試次數刪列、刪無關投影、簡化值。每一步重算答案並保留關係前提、原模式和失敗類型。錯值縮成語法錯、空輸入或超時都要拒絕。測試至少一個確實縮小的案例。
3. 對模擬輸出注入共通錯值、欄序反轉、重複欄、少一筆重複列、1 變 1.0、兩側同拒、非 JSON 及 timeout，全部應被抓到。有效變換須通過。確認無序比較保留重數後才能開放無序查詢。
4. seed 42 的 100 對須覆蓋七種情境，每種至少兩種結構。舊版須自行找到靜默錯值和誤拒，明確別名對照通過。新版要跑同批並重播舊反例。若發現新缺陷，先確認轉換合法性，留下最小重現與獨立期望，分開報告。已修缺陷沿用既有 Rust 測試。新增架構回歸須註冊於 architecture_harness.py。

## 3 · CI 與後續範圍

本輪先量測 100 對單模式和雙模式的時間，記錄 CLI 次數。將快速單元測試納入既有 Python 測試探索。若固定 seed 在現行版本無誤報且耗時可接受，再於現有 CI 重用剛建好的 binary 加單模式 smoke。失敗時保留可重播檔案。未滿足條件時寫明量測與限制。先不新增排程。

後續依耗時決定 nightly 5,000 對與 release 50,000 對的取樣比例。再擴充 parallel、spill、budget 並驗證實際執行路徑。下一批關係依序評估 CTE、等值 INNER JOIN、完整排序與 Top-N。最後才處理 NULL／MISSING 下的分割、聚合合併與非全序結果，先寫清楚語意和負向對照。保留 Lean、DuckDB differential 與現有架構契約。

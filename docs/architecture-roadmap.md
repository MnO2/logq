# logq 重複修復分析與架構重構路線

三個階段都已完成。這份文件保留分析依據，記錄每個決策現在由誰負責，以及哪些風險還在。實作細節見 [architecture.md](architecture.md) 的「Binding names to columns」與「Progress of a parallel scan」。

[執行器](../scripts/architecture_harness.py) · [跨子句契約](../tests/architecture_contracts.rs) · [綁定的等價轉換測試](../tests/planner_metamorphic/binding.rs) · [掃描進度的模型](../src/execution/pipeline/progress_tests.rs)

## 證據與限制

歷史固定在 `2f3555b`。851 筆提交中有 830 筆非合併提交，98 筆標題以 fix 加左括號、冒號或空白開頭，忽略大小寫。

| 區域 | 98 筆中曾改動指定路徑的提交數 | 代表性修復，依時間排列 |
| --- | ---: | --- |
| 欄位綁定 | 13 | `b8ba06b` 複合別名 → `ff10b47` HAVING 與 DISTINCT → `a10f165` ORDER BY 讀分組鍵 → `8251fb2` HAVING 解析 → `0e92ef2` DISTINCT 排序 → `702b36f` 分組欄位命名 |
| 掃描與記憶體 | 14 | `bf955a1` 預留與背壓 → `f13587a` worker 數影響成敗 → `60d777b` 下一批無法交付 → `ba423ce` 喚醒錯誤 worker → `34a1918` 上游持有預算時無法讀取 |
| 集合運算執行器 | 3 | `1eae8d2` 位置對齊、`5239ddc` 異質 UNION 排序 panic，最後到 `2f3555b` 引入共用決策 |

數字只量到檔案改動。一筆提交可能修多個問題，改名、早期單檔實作、未標 fix 的修復會漏算。

重構前的假設有兩處需要修正：

- 原本認為「沒有證據顯示舊錯誤仍能重現」。這對歷史上的個別案例成立，但同一類的錯誤還在。`GROUP AS` 收集的列混入內部欄位並覆蓋同名欄位；固定格式的未知欄位在部分寫法下變成 NULL；開啟中的 pipe 在錯誤發生後讓平行查詢卡住。三者都由重構消除，並有契約測試。
- 原本只列出三處重複推導輸出欄位。實際有八處，另外分組鍵的解析與命名有兩套完整實作，一套在 AST 上，一套在 lowering 之後。

## 1 · 一個查詢區塊只決定一次欄位身分（完成）

**原因。** 各階段改寫 AST，再用改寫後的名字重新查找。名字可能已經指向別的欄位。

**結果。** `Projection` 以 SELECT 清單的位置識別欄位，獨自決定名字與序號的意義，以及同名時列裡還留著哪一欄。`GroupedSelect` 一次綁定整個分組區塊，各子句查找名字的順序集中在 `Clause::tiers` 一張表。綁定後的運算式 (`Bound`) 不再被查找。每個分組區塊都規劃成 grouping、HAVING、projection，恆等的 projection 省略。

移除 `having/{mod,compound,distinct_order}.rs`、`order_by.rs`，以及 `parser/group_by.rs` 中的第二套分組鍵解析。

**驗證。** 新舊 planner 對隨機產生、刻意重用名字的查詢逐一比對計畫與結果。差異只有三類：上述錯誤的修正、相同聚合只算一次、同時有兩個規劃錯誤時回報另一個。之後另一組獨立的產生器（18,900 筆查詢，舊版與新版各跑一次，新版再跑四個執行緒與 256 KiB 預算）多找到一類：`SELECT x, x AS o ... GROUP BY k + 1 AS x, o` 的兩個欄位是同一個運算式，舊版卻讓第二欄回傳另一個分組鍵。新版兩欄相同，已有單元測試。

## 2 · 掃描的等待條件是可測的狀態轉移（完成）

**原因。** 記帳、准入、進度與同步混在各個 sink 裡。帳目正確不代表管線能前進。

**結果。** `MorselWindow` 決定哪個 morsel 可以進行，`Turn::when_refused` 決定預算不足時等待、放行或失敗，`OrderedExchange` 負責鎖與喚醒。串流、聚合、top-N 與平行排序輸出共用。`progress.rs` 開頭的表列出每個等待點與解除它的事件。framer 讀取時把持有的資源留在 `FramerLink`，停止掃描不必等待外部的寫入者。

**驗證。** 模型使用同一組決策函式，窮舉小型掃描的所有事件順序，沒有卡住的狀態。把規則換回歷史上的四種寫法，模型都找得到死結。`app/reservation_tests.rs` 對每個有狀態的運算子與每個平行 sink 各跑一個查詢，分別讀完、遇到輸入錯誤、讀到一半放棄，確認串流釋放後查詢的記帳歸零。

**重構期間自己引入又移除的一個死結。** 聚合 sink 一度由啟動 worker 的執行緒（也就是消費者）替每個 worker 預先認領第一個 morsel。已啟動的 worker 若先一步領走視窗內最後一個 morsel，消費者就在等一個只有自己能推進的視窗。契約測試與模型都沒有涵蓋這條路徑，是 Lean 差分測試在三個小檔案、兩個執行緒的查詢上碰到的。現在等待視窗的認領是 `Worker` 的方法，這個型別只能在 worker 自己的執行緒上取得，而且不能傳給別的執行緒。啟動 worker 的執行緒只有 `OrderedExchange::claim_first`，它只拿視窗內現有的 morsel，不會等待，而且在任何 worker 啟動前一次領完。原本的競態無法用測試穩定重現，所以契約測試檢查的是這條規則本身：視窗滿了就回傳空的範圍。

## 3 · 集合運算維持原設計（完成）

隨機集合運算查詢在 row、batch、平行與 spill 四條路徑上沒有差異，所以沒有重構。只收斂一處重複：同名欄位取最後一欄的規則改用 `Projection`。

## 契約

```sh
python3 scripts/architecture_harness.py                          # 全部，約 40 秒
python3 scripts/architecture_harness.py --suite binding
python3 scripts/architecture_harness.py --suite progress --repeat 5
python3 -m unittest discover -s scripts -p 'test_*.py'           # 執行器本身
```

| 套件 | 測試數 | 防止的退化 |
| --- | ---: | --- |
| binding | 40 | 同名、序號、隱藏欄、錯誤作用域、巢狀查詢、volatile 運算、內部欄位外洩、調換 SELECT 順序改變意義 |
| progress | 25 | 預算吃緊時卡住、喚醒錯誤的 worker、遺失喚醒、開啟中的 pipe、輸出前綴和首錯順序改變、重讀 stdin、查詢結束後預留未歸還 |
| alignment | 12 | 位置覆蓋、私有欄位外洩、異質排序、延遲錯誤、EXCEPT 去重與 spill |
| optimizer | 8 | 規則開關漏到別的查詢、子查詢或分支沒有沿用、全開時與正式計畫不同、誤報改寫或拒絕 |
| positions | 5 | 錯誤標到另一個相似的運算、兩個彙總都失敗時標到較晚的列、位置讓相同的運算式變得不相等 |

較大範圍的檢查分開執行：`scripts/verify.sh`（Lean 證明與全部測試）、`scripts/duckdb_diff_fuzz.py`（以 DuckDB 為準的隨機查詢，五條管線）。

## 還在的風險

- **執行端仍以字串定址欄位。** 區塊之間只剩名字。`SELECT * FROM a LEFT JOIN b` 的同名欄位、衍生表中重複的欄名、未限定而有歧義的名字，都保留既有語意。要改變需要先決定語意，屬於不相容變更。
- **沒有 schema 的格式只有列知道自己的欄位。** ORDER BY 對這類名字仍在執行時判斷先讀輸入或輸出。
- **未滿一個 chunk 的 stdin 資料。** 多執行緒下，該部分的錯誤要等 chunk 滿或 pipe 結束才回報。單執行緒會立即回報。
- **模型小於實際管線。** 它涵蓋最多 3 個 worker 與 4 個 chunk，沒有涵蓋 spill 運算子內部與輸出格式化執行緒，也只描述串流來源：依編號認領檔案 morsel 的路徑不在模型裡，上面那個死結就落在這個缺口，現在由型別與一個單元測試防止。
- **`app/batch_output.rs` 的格式化執行緒池** 有自己的佇列，因為提交者就是消費者，協定不同。

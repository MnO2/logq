# Optimizer differential 與錯誤語意的共同驗收

**核心問題是同一份輸入與 SQL 經過最佳化後，使用者觀察到的第一個錯誤和先前輸出是否改變。** 例如前兩列能轉型、第三列失敗，串流查詢應先印兩列，完整排序應印零列，前綴 LIMIT 2 應成功。三者各有自己的期望。每句各跑兩個計畫，不能把三句互相比成等價。

## 0 · 已交付的黑箱基準

從 repo 根目錄執行。使用 Python 3.9+ 標準庫、Bash、Git 和 Cargo。先檢查工作樹，對照版只包含已提交的來源。若有 Rust 修改，須先釐清兩邊的來源差異。

```sh
git status -sb
git rev-parse HEAD
cargo build --locked --all-features --bin logq
python3 -m unittest discover -s scripts -p 'test_optimizer_error_harness.py'
ref=$(bash scripts/build_optimizer_reference.sh HEAD)
python3 scripts/optimizer_error_harness.py target/debug/logq --reference "$ref" --seed 42 --rounds 3
python3 scripts/optimizer_error_harness.py target/debug/logq --reference "$ref" --seed 137 --rounds 10
```

[建置腳本](../scripts/build_optimizer_reference.sh) 在獨立暫存目錄解開指定 commit，僅移除 [optimize_plan](../src/logical/optimizer.rs) 中三個 pushdown 呼叫。函式未被使用的編譯警告屬預期。保留其他 rewrite、binding、實體規劃及執行器。腳本印出 binary 路徑，重複測試可共用。結束後可用下列命令清除該次建置產物，暫存來源仍保留。

```sh
root=$(dirname "$(dirname "$(dirname "$ref")")")
cargo clean --manifest-path "$root/Cargo.toml" --target-dir "$root/target"
```

[黑箱 harness](../scripts/optimizer_error_harness.py) 每輪隨機化合法前綴長度及數字字串。13 個 SQL 模板各跑檔案與強制 stdin row 兩種設定，每個設定驗證兩個 binary 各自符合獨立答案。比較退出碼、逐位元組 NDJSON、CAST 的 SQL 欄位位置或損壞 JSON 的來源行號。路徑、提示文字不納入比較。每次呼叫上限 10 秒。失敗列出首例的 seed、零起算 index、SQL、兩表內容與兩側結果。相同 seed 跑 index + 1 輪可重現。退出碼 0 全過、1 不符、2 參數錯誤。

| 情境 | 驗收重點 |
|---|---|
| join、guard、reverse | 純條件下推。保護條件在 CAST 前可避開錯誤，反序則先印合法前綴再報錯 |
| empty、first | 右表空時無配對可求值。兩側都不能轉型時，第一個 CAST 的位置必須正確 |
| having、aggregate | COUNT 可下推。SUM 的輸入轉型失敗即使會被 HAVING 排除也必須報錯 |
| union、branch | LIMIT 在左支滿足時不碰右支，跨入右支才在左側輸出後報錯 |
| stream、sort | 同一 CAST 失敗，串流保留前綴，完整排序零輸出 |
| limit、read | 壞 JSON 位於需求之外時成功，讀到時保留前綴並報正確行號 |

**基線 6c1d421**。seed 42 三輪通過 78 組比較、156 次查詢，seed 137 十輪通過 260 組比較、520 次查詢。各另驗六份 EXPLAIN。對 join、having、union 分別檢查 Filter 在 CrossJoin 或 GroupBy 的哪一側，以及 Limit 節點數。這僅證明三個代表查詢真的改變了計畫。若 EXPLAIN 格式變更，先確認實際計畫。

```sh
# 只驗獨立答案，不能宣稱已做 differential
python3 scripts/optimizer_error_harness.py target/debug/logq
# 負向控制，故意將正式版當對照版，預期退出 1 且三個 plan 檢查失敗
python3 scripts/optimizer_error_harness.py target/debug/logq --reference target/debug/logq --rounds 1
```

## 1 · 測試專用的規則控制（Opus 本輪）

目前兩份 binary 可獨立驗收。長期工具應在同一份原始碼選擇規則，避免靠改寫檔案維護版本。保留原始基準，建置腳本依賴舊函式形狀，改造後仍可用 6c1d421 重跑兩邊。

- 閱讀 src/logical/parser/mod.rs 的所有 optimize_plan 入口，包括子查詢與 set operation。保持原本順序和必要轉換。以每次查詢獨立的設定控制 push_limit_into_union_all、push_having_below_groupby、push_filters_below_joins。預設全部開啟。禁止跨查詢可變全域設定。正式版的 CLI 與環境變數行為保持不變。
- 透過測試專用 runner 或 feature 提供三位元 mask。000 只停這三條，111 必須與正常 CLI 一致。對固定小集合跑全部八種組合。至少一個 HAVING 與 JOIN 組合案例須證明先後兩條規則都改變了計畫。區分規則被呼叫、真的改寫和刻意拒絕改寫。
- 先用測試證明規則確實可關閉、子查詢設定一致、同時跑相反設定無互相污染。不要宣稱關閉了 parser 的 equi extraction 或執行器的 pair evaluation。這兩者仍由獨立答案監督。

## 2 · 共用生成器與答案（Opus 本輪）

新增 scripts/optimizer_error_fuzz.py。沿用現有 metamorphic_fuzz.py 的 seed/index、artifact 和 shrink 經驗，共用能獨立抽出的部分。既有工具和 corpus 必須仍能使用。每個 case 包含結構化查詢、原始資料 bytes、故障位置、模式與獨立答案。**同一 case 在所有 mask 使用完全相同的 SQL 和資料。**

1. 涵蓋上表所有情境。隨機化 SQL 結構，包括可交換的純條件、AND／OR 的短路位置、JOIN 兩側與空表、同鍵重複列、聚合是否可失敗、UNION ALL 左右長度、LIMIT／OFFSET。刻意安排故障在需求邊界前、當下和之後。用小整數及明確順序，排除 volatile 和未規定的順序。不能將會失敗的條件任意交換當成等價式。
2. 由小型 Python 參考求值器依輸入順序產生事件，記錄輸出列及第一個可見錯誤。JOIN 使用直接雙迴圈，分組先完成聚合，排序先消耗輸入，LIMIT 只拉需要的列。SQL renderer 記錄各故障節點的 span。不得從 logq 實際輸出推導期望。另測兩個競爭錯誤、第二個 CAST 才失敗、完全不觸發故障、重複列與零列輸出。
3. 比較每個 mask 與答案，也比較不同 mask。分類為共通錯誤、規則差異、跨模式差異、計畫未改寫、timeout、panic 或工具錯誤。保留完整 stdout/stderr。前綴不得排序、去重或拋棄。區分來源行號與 SQL span。只正規化已知非語意差異。禁止把兩邊非零退出視為相同。
4. 測試注入錯誤，包括兩邊一起遺失前綴、第一個錯誤被替換、隱藏的錯誤提前、型別或欄序改變、panic、timeout、mask 被忽略。每個變異都要觸發對應失敗。不能以此替代實跑 logq。

## 3 · 重現、縮減與驗收（Opus 本輪）

建議 CLI 如下。這些是待實作的命令，runner 建置方式與實際參數須寫入 docs/verification.md。

```sh
python3 scripts/optimizer_error_fuzz.py --runner "$runner" --seed 42 --cases 100 --masks 000,111 --modes file,row --out target/opt42 --shrink
python3 scripts/optimizer_error_fuzz.py --runner "$runner" --seed 137 --cases 100 --masks 000,111 --modes file,row --out target/opt137
python3 scripts/optimizer_error_fuzz.py --runner "$runner" --seed 42 --index 17 --masks all --modes file,row
python3 scripts/optimizer_error_fuzz.py --runner "$runner" --replay target/opt42/first.json
```

- seed + index 單獨生成與整批一致。每 100 例須涵蓋 13 種情境，每條規則至少一個實際改寫及一個應拒絕的對照。另選至少 13 個案例涵蓋所有情境跑八種 mask。輸出案例數、執行數、規則命中、成功／預期錯誤及耗時。漏跑、零覆蓋與未知模式均非零退出。
- JSON artifact 存版本、commit、seed、index、SQL、原始輸入（可用 base64）、模式、mask、計畫差異、期望與實際 Outcome。重播直接讀資料，僅接受 CLI 指定的 runner 和白名單選項。成功時無 first.json 可用，須以受控變異產生真實可重播反例。
- 有界 shrink 依序刪列、簡化條件、縮小 LIMIT 和值。重新計算 span、答案及觸發條件，保留同一失敗類型、相關 mask 差異與必要規則命中。保留原檔和縮減檔。至少展示一次縮小、在變異版重現、正常版通過。
- PR 先跑單元測試及固定小矩陣。先量測成本，穩定後才加入 CI，避免每次 PR 編譯兩份完整 repo。保留現有 Lean、DuckDB、架構契約及 metamorphic 驗證。

## 4 · 後續

待三條規則穩定後評估 redundant star map、group projection dedup、COUNT DISTINCT，再將平行與 spill 納入。實體最佳化、OOM／磁碟故障注入和任意 SQL 全語意解譯器另行規劃。

請在 logq repo 直接實作、測試並交付一套結合 Optimizer Differential Testing 與 Error Semantics Fuzzing 的工具。先讀 CLAUDE.md、docs/optimizer-error-roadmap.md 全文、scripts/optimizer_error_harness.py、scripts/test_optimizer_error_harness.py、scripts/build_optimizer_reference.sh。完成 roadmap 第 1–3 節。請交付可執行程式、回歸測試、重播與縮減範例、文件與實測報告。第 4 節留待後續。

先保護未提交及未追蹤檔案，記錄 git status -sb 與 git rev-parse HEAD。不要 reset、切換目前分支、push 或 merge。基準 6c1d421。先在修改 Rust 前執行以下步驟，保留 ref 路徑供回歸驗收。如果 HEAD 已移動，先查差異。歷史基準要用同一 revision 的兩份來源，勿將跨版本差異當規則差異。

```sh
cargo build --locked --all-features --bin logq
python3 -m unittest discover -s scripts -p 'test_optimizer_error_harness.py'
ref=$(bash scripts/build_optimizer_reference.sh HEAD)
python3 scripts/optimizer_error_harness.py target/debug/logq --reference "$ref" --seed 42 --rounds 3
python3 scripts/optimizer_error_harness.py target/debug/logq --reference "$ref" --seed 137 --rounds 10
```

基準為 78 與 260 組比較全過，各另驗六份計畫。另跑一次 --reference target/debug/logq --rounds 1，應退出 1 並抓到三個計畫錯誤。這是負向控制。保留獨立黑箱驗收，不要放寬判定或刪案例。

1. 先讀 src/logical/optimizer.rs、src/logical/parser/mod.rs、src/logical/parser/from.rs、src/execution/stream/join.rs、tests/join_execution.rs、scripts/metamorphic_{fuzz,model,shrink}.py 和 docs/verification.md。先寫會失敗的測試，建立每次查詢獨立的測試 runner。讓三個 pushdown 規則可分別控制。涵蓋子查詢、set operation 與並行隔離。保持正常 CLI 及預設規則順序。記錄哪些規則真的改變了計畫，以 111 對照正式 CLI。000 仍共用其他最佳化及執行器。
2. 實作 scripts/optimizer_error_fuzz.py。用同一個結構化 case 產生 SQL、輸入、預期輸出前綴、第一個可見錯誤與位置。每個 mask 和輸入模式共用同一案例。以獨立 Python 模型判定兩側。涵蓋 roadmap 的 13 種情境，隨機改變 SQL 結構及故障位置。不能只換常數、匯入固定 harness 的 cases、只比較 exit code 或將兩個同錯結果判成通過。
3. 依 roadmap 第 3 節實作 seed/index、artifact、replay、shrink 和覆蓋統計。先用故障注入證明判定器能抓到共通錯值及個別規則退化。至少交付一個可在受控變異下重播、縮小且原版通過的案例。不要把故意破壞語意的程式留在正式執行路徑。遇到未知差異，先排除 oracle 錯誤，保留最小重現與獨立期望。真實引擎修正另列，勿自行重定義公開語意。
4. 實跑兩組 seed 各 100 例，另挑至少 13 例涵蓋全部情境跑八個 mask。核對每條規則有命中與拒絕案例，並證明 HAVING 與 JOIN 可在同一查詢先後改寫。量測 CI 成本，更新 docs/verification.md 和 CHANGELOG.md。新架構回歸依 CLAUDE.md 註冊。若改到 Lean 所建模的語意，依規定同步模型、proof、audit 與 differential regression。
5. 重建 CLI 再跑原始黑箱基準與下列適用檢查。若 optimizer 函式形狀已改變，沿用修改前保存的 ref 做回歸，另用新 runner 做同版的 mask 對照。確保讀者能重現兩種驗收。

```sh
python3 -m unittest discover -s scripts -p 'test_*.py'
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo clippy --all-targets --all-features -- -D warnings
cargo test --locked --all-features
python3 scripts/architecture_harness.py
./scripts/verify.sh
git diff --check
git status -sb
```

若有 DuckDB CLI，另跑 python3 scripts/duckdb_diff_fuzz.py --queries 1500 --seed 42。最後用繁中列出變更、runner 建置和重播命令、mask 定義與命中率、生成案例數與實際執行次數、首錯和前綴如何判定、縮減前後差異、CI 耗時、未跑項目及剩餘風險。清楚區分預期錯誤、注入變異和真實缺陷。請完成實作與驗證後再交付。

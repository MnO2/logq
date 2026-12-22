請在 logq repo 根目錄直接實作 Fault Injection Testing 與 Resource Boundary Fuzzing 的共用工具，完成 docs/fault-boundary-roadmap.md 第 1–3 節。交付 Rust 測試 runner、Python 生成器、驗收測試、重播與縮減示例、文件和量測報告。請做到實跑驗收，不要停在計畫。

先讀 CLAUDE.md、docs/fault-boundary-roadmap.md、scripts/fault_boundary_harness.py 和 scripts/test_fault_boundary_harness.py。基準為 b767693。先確認目前 HEAD 和工作樹。保留既有未提交及未追蹤檔案，尤其其他 harness 和交接文件。不要 reset、切換分支、push 或 merge。

在修改 Rust 前跑以下基線。

```sh
git status -sb
git rev-parse HEAD
cargo build --locked --all-features --bin logq
python3 -m unittest discover -s scripts -p 'test_fault_boundary_harness.py'
python3 scripts/fault_boundary_harness.py target/debug/logq --seed 42 --rounds 3
python3 scripts/fault_boundary_harness.py target/debug/logq --seed 137 --rounds 10
cargo test --locked --all-features --lib a_query_gives_back_what_it_charged_however_it_ends
```

基準為 240/240 和 660/660，含 100 次建檔失敗及 100 次寫入失敗。這是兩組不同的子程序測試。若版本或平台有差異，確認真正原因並報告。保留黑箱契約，不要以取消注入、放寬期望、跳過算子或吞掉錯誤使其通過。

1. 先讀 src/execution/spill/{mod,io}.rs、src/execution/memory.rs、src/execution/sort_spill.rs、src/execution/pipeline/{chunked,planner,progress}.rs、src/app/reservation_tests.rs。參考 examples/optimizer_rules.rs 與 scripts/optimizer_error_fuzz.py 的測試工具隔離和重播方式。先寫會失敗的測試，分開實作事件追蹤、故障注入和邊界生成。保留正式 binary 的行為，不新增公開故障開關，不用 process-global 可變計數。
2. 在每次查詢獨立的上下文記錄 create、write、read、reservation 事件。先跑正常路徑再注入指定事件。小型單執行緒案例枚舉每個可達序號，另加不可達對照。並行案例按邏輯位置定位。補短讀寫、Interrupted、截斷和拒絕後原 charge 不變的契約。不要真的填滿磁碟或讓主機記憶體耗盡。
3. 依 roadmap 交付 scripts/fault_boundary_fuzz.py。涵蓋 sort、group、distinct、join、setop 及 parallel sink。測預算、reservation、排序合併、worker 臨界值的前一格、等值和後一格。每項必須有真實執行證據，區分配置了 hook、路徑實際執行、故障實際命中與未命中對照。失去覆蓋要非零退出。
4. 同一個 runner 程序內驗證正常、故障及恢復。每次結束在程序存活時檢查 MemoryTracker、最後一個檔案 handle、worker 和等待者。涵蓋完整消耗、提前放棄、錯誤前綴與取消。注入漏命中、吞錯、錯誤前綴、資源未釋放及 timeout 等負向對照，證明判定器能抓到。watchdog 只能終止失控的測試子程序，不能視為正常清理。
5. 依 roadmap 實作 seed/index、JSON artifact、replay 和有界 shrink。兩組 seed 各跑 100 例，另跑小型全序號集合。展示至少一個受控變異的原始與縮減反例，變異下重現、正常版本通過。新發現的引擎缺陷先給最小反例及獨立期望，與工具變更分開處理。不要擅自更改 SQL、錯誤順序或記憶體預算契約。
6. 更新 docs/verification.md 和 CHANGELOG.md，記錄精確建置、測試、重播指令及 CI 耗時。新架構回歸依 CLAUDE.md 註冊。重建 CLI 重跑兩組黑箱基準，再執行以下驗證。涉及 Lean 建模語意時同步模型、證明、audit 與回歸。

```sh
python3 -m unittest discover -s scripts -p 'test_*.py'
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo clippy --all-targets --all-features -- -D warnings
cargo test --locked --all-features
python3 scripts/architecture_harness.py
python3 scripts/architecture_harness.py --suite progress --repeat 5
./scripts/verify.sh
git diff --check
git status -sb
```

最後用繁中列出變更檔案、可複製命令、各算子跨界證據、各類注入的實際命中與未命中數、資源快照、縮減前後差異、CI 成本、未跑項目與風險。清楚區分預期故障、受控變異、真正缺陷及僅能由程序退出保證的回收。

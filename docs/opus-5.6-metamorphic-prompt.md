請在 logq repo 根目錄直接實作並驗證 SQL metamorphic fuzzer。交付可執行程式、測試、失敗重播與縮減、使用文件和實測結果。請完成 docs/metamorphic-fuzz-roadmap.md 第 1、2 節，以及第 3 節的本輪量測與 CI 評估。先讀 CLAUDE.md、該 roadmap、scripts/metamorphic_harness.py、scripts/test_metamorphic_harness.py、tests/planner_metamorphic/binding.rs、src/logical/binding/grouping.rs 和 scripts/duckdb_diff_fuzz.py 相關段落。

先記錄基線並保護工作區，包含未追蹤檔案。不要 reset、切換目前分支、push 或 merge。原本的別名缺陷已於 d049ee7 修正，請以實際 HEAD 為準。不要重做其他架構重構。

```sh
git status -sb
git rev-parse HEAD
cargo build --locked --all-features --bin logq
python3 scripts/metamorphic_harness.py target/debug/logq --seed 42 --rounds 3
python3 -m unittest discover -s scripts -p 'test_*.py'
```

1. 依 roadmap 第 0 節用 git archive 隔離建置 9cafee0。現有黑箱驗收在舊版應有 18/84 次失敗，包含成功退出卻算錯及合法查詢被拒。409269d 基準為 84/84 通過。保留這套獨立驗收，不修改它來過關。
2. 先寫會失敗的測試，再新增 scripts/metamorphic_fuzz.py 及必要模組。實作 roadmap 的 CLI、五種關係、七種情境、獨立答案、嚴格欄位比對、可重現 seed/index、失敗分類與統計。使用 Python 3.9+ 標準庫。隨機化查詢結構與資料，不得匯入固定 harness 生成器、硬編歷史 SQL、以正規表示式改 SQL 或只比執行管線。模擬兩句一起算錯，證明獨立答案能抓到。
3. 完成 JSON artifact、直接 replay 與有界 shrink。跑 roadmap 第 2 節所有命令。用相同 seed 在新舊 binary 各跑 100 對，列出七種情境的結構覆蓋。舊版須找回兩類缺陷，留下原始與縮減反例，在舊版重播確認同類失敗，在新版重播確認修復。若舊版無法取得，交代原因並用故障注入驗證，不可宣稱歷史驗收通過。
4. 若發現未知差異，先檢查轉換前提與 oracle。真實引擎缺陷留下最小 SQL、JSONL、期望和實際結果，獨立回報，不擅改公開語意、不跳過失敗或放寬比對。本輪聚焦測試工具，不展開 P1/P2 或新增定時任務。
5. 實測單模式和雙模式耗時，依 roadmap 判斷是否加入 PR smoke。更新 docs/verification.md 與 CHANGELOG.md。執行下列驗證及 CLAUDE.md 中適用的檢查。若調整共用 DuckDB 工具，另跑原有 1500-query differential suite。

```sh
python3 -m unittest discover -s scripts -p 'test_*.py'
cargo test --locked --all-features --test planner_metamorphic
python3 scripts/architecture_harness.py --suite binding
python3 scripts/metamorphic_harness.py target/debug/logq --seed 42 --rounds 3
python3 scripts/metamorphic_harness.py target/debug/logq --seed 137 --rounds 10
git diff --check
git status -sb
```

最後用繁中列出變更檔案、可複製的執行與 replay 命令、各關係適用條件、新舊版結果、縮減前後大小、CI 成本與決定、未跑項目及風險。區分固定 harness 的執行次數、新生成器的查詢對數、不同的缺陷根因數。交付前核對乾淨環境能依文件重現。

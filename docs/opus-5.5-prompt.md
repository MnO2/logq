# 給 Opus 5.5 的實作任務

請在目前的 logq Rust repo 直接完成以下兩個可獨立驗收的重構。目標是消除歷史上反覆出錯的決策重複，維持對外語意與效能。請讀取 CLAUDE.md、docs/architecture-roadmap.md、docs/architecture.md、docs/verification.md、scripts/architecture_harness.py 和 tests/architecture_contracts.rs。查閱 roadmap 指向的原始碼與 git show，根據目前程式碼修正假設。請實作並驗證，勿只交計畫。

## 起點

- 先記錄 git rev-parse HEAD、git status --short、git diff 和 staged diff。分析時 HEAD 是 2f3555b，另有 90 個已修改檔案。保留所有既有變更，禁止 reset、清理、覆蓋或混入他人的變更。若工作樹已有部分解法，沿用並補齊。
- 跑 python3 scripts/architecture_harness.py --timeout 900 建立基線。原工作樹 31 個測試通過。歷史錯誤是設計風險的證據，請勿假定它們仍會失敗。若基線有差異，先縮小到個別測試並記錄。
- 先寫測試再改實作。行為保持型重構先寫 characterization tests，發現新 bug 則先留下能重現的失敗案例。新增關鍵測試也要登錄到 harness。禁止刪除、忽略測試、放寬斷言或靠調高資源上限過關。

## A · 欄位綁定

從 src/logical/having/{compound,distinct_order}.rs、parser/{post_select,group_by,binder,setop}.rs、order_by.rs 與 expr_match.rs 追蹤一個欄位從 SELECT 原始位置到實體投影的過程。先列出哪些決策重複、哪些因子句語意必須不同。

讓靜態投影的身分、同名覆寫與可見性有單一來源。沿用 OutputLayout、OutputSlot、ColumnIndex 和既有 expression matching 能提供的資訊。先讓 DISTINCT ORDER BY 和最終投影共用，再遷移分組鍵與 HAVING 所需的映射。不要把顯示名稱當唯一身分。保持動態星號、重複別名、序號、隱藏欄、輸入優先與輸出優先的差別、volatile 求值次數、NULL/MISSING 和錯誤診斷。用測試核對遷移前後的目標位置與結果，刪除被取代的推導。若某一層確實無法共用，列出最小反例並保留該層的特有規則。

跑 binding、alignment 兩個 suite 及 cargo test --locked --all-features --test planner_metamorphic。完成 A 的驗收後再做 B，保持兩部分可獨立回退。

## B · 平行掃描的等待與進度

在 src/execution/pipeline/{streaming_sink,chunked}.rs 和 src/execution/memory.rs 追蹤 claim、reserve、emit、release、cancel、error cutoff。先寫決定性測試重播下一批受阻、不同 worker 競爭喚醒、join 持有預算、等待中取消及首錯前綴。把批次交付和 chunk 讀取的等待條件分別抽為可測的純決策，明確記載每個等待對應的解除事件與通知者。保留現有鎖的順序、單一到期等待者、有界預讀、RAII 釋放及在途資料的例外邊界。禁止無界緩衝、停用平行、強制 materialize、依賴 sleep 或偷偷改變預算語意。

跑 python3 scripts/architecture_harness.py --suite progress --repeat 5。確認真的走到 ChunkedStream 和 HashJoinProbe，並檢查取消、開管 LIMIT 與資源釋放。集合運算保留現有 plan_setop_alignment 和 UniformSchemaTracker。只有可重現的跨路徑差異才做最小修復，不展開第三個大重構。

## 完成條件

跑完整 harness、cargo fmt --all -- --check、cargo clippy --all-targets -- -D warnings、cargo clippy --all-targets --all-features -- -D warnings、cargo test、cargo test --all-features。依 repo 規則處理 Lean 驗證、差分測試和文件。對受影響的查詢做同資料、同設定、先核對答案的前後效能比較。若有環境限制，列出未完成檢查與原因。

以繁體中文回報每階段移除了哪些重複決策、現在由哪個型別或函式負責、測試及效能結果、殘餘風險。清楚分開原有問題與本次造成的變化。不要宣稱已消除所有未來錯誤。

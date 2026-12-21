請直接在 logq repo 根目錄 實作、測試並交付以下修正。先讀 CLAUDE.md、docs/architecture-roadmap.md、docs/architecture.md 的 binding 與 parallel scan 章節。再讀 [第二輪 roadmap](architecture-roadmap-round2.md)，依下列命令重現基線。

```sh
cat docs/architecture-roadmap-round2.md
git status -sb
git rev-parse HEAD
cargo build --locked --all-features --bin logq
python3 scripts/review_harness.py target/debug/logq
```

基準為 28005be，原契約 64/64，新矩陣 86/122。請保護現有修改。若 HEAD 已移動，先確認哪些缺陷仍在，勿重設分支。先處理靜默錯值，接著補模型與邊界契約。分開交付可獨立審查的 diff，無需 push 或 merge。

首要問題可用兩筆 JSONL 重現。

```jsonl
{"id":1,"o":{"p":2}}
{"id":2,"o":{"p":1}}
```

`select id as a, id as p, p+1 as r from it group by id,o.p order by a` 應得 r=[2,3]，目前成功退出卻是 [3,2]。交換前兩項就改變結果。把 p 別名改 z、分組只留 id 時還會誤拒。若明寫 o.p AS p 則應保持 [3,2]。

1. 先將第二輪 harness的失敗與對照案例落到 tests/planner_metamorphic/binding.rs，以獨立期望值驗證六種排列、輸出順序、錯誤種類及 row/batch。註冊到 scripts/architecture_harness.py 並確認紅燈。不能只比各管線一致，也不能放寬斷言、刪測試或改第二輪 harness來過關。
2. 查 src/logical/binding/grouping.rs 的 GroupKey.select_alias、resolve_keys 和 Tier::KeyAlias。用區塊內完整的別名與 KeyId 關係保留所有合法別名，分開解析 GROUP BY 的引用與後續可見名稱。保留現有作用域、tier 優先序、明確鍵名、同名衝突、volatile 及位置語意。避免把 first 改 last、全域替換 AST 或新增第二套 binder。依第二輪 roadmap 第 2 步加測邊界與變異，交代相容性和規劃成本。
3. planner 綠燈後獨立完成 roadmap 第 3 步的檔案啟動模型及負向控制。再做第 4 步的 JOIN 和錯誤前綴對照。若沒有反例，保留現有執行架構。若有反例，先交付最小重現，能保持相容的修正獨立處理。不要自行改公開 SQL 語意。
4. 更新 docs/architecture-roadmap.md 與受影響的契約數、設計和驗證文件。重建 CLI 再跑第二輪 harness，要求 122/122。跑 python3 scripts/architecture_harness.py、python3 scripts/architecture_harness.py --suite progress --repeat 5、python3 -m unittest discover -s scripts -p 'test_*.py'、cargo fmt --all -- --check、兩種 feature 設定的 cargo clippy --all-targets -- -D warnings、cargo test --all-features 和 ./scripts/verify.sh。涉及 Lean 已建模語意時按 CLAUDE.md 同步 proof、audit 與 differential regression。若裝有 DuckDB CLI，跑 python3 scripts/duckdb_diff_fuzz.py --queries 1500 --seed 42。
5. 最後用繁中列出修前與修後結果、每個決策由何處負責、變異如何被抓到、變更檔案、實跑命令與未跑原因、剩餘風險。不得把未執行項目寫成通過。

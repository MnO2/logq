# logq 第二輪架構審查與 roadmap

**建議暫緩結案。** 先修分組鍵的別名解析。掃描進度保留上一輪設計，擴充模型覆蓋。未發現需要全面重寫執行器的證據。

審查 logq master，HEAD 28005be53addc676c25c208098f1ed8075484dbf。合併第一父為 2f3555b，實作以 d363bfc 快照至 HEAD 的差異為主。抽查 binding、GROUP AS 輸入、排序、掃描啟動與測試。未執行舊版，不能斷言是本輪引入。舊版 d363bfc 的 parser/group_by.rs:248–252 也有挑第一個等價表達式的邏輯。

## P1 · 調換兩個輸出欄位會改變第三欄的值

輸入 JSONL 如下。

```jsonl
{"id":1,"o":{"p":2}}
{"id":2,"o":{"p":1}}
```

```sql
select id as a, id as p, p+1 as r from it group by id,o.p order by a
select id as p, id as a, p+1 as r from it group by id,o.p order by a
```

兩句都成功。第一句的 r 是 [3,2]，第二句是 [2,3]。按 src/logical/binding/grouping.rs:83 的 SELECT 優先序，KeyAlias 優先於 ImpliedKeyName，因此這兩句都應得到 [2,3]。若明寫 GROUP BY id,o.p AS p，則明確鍵名優先，兩句都應為 [3,2]。這個對照可擋住無條件讓輸出別名優先的錯修。

**同根的誤拒。** 把別名 p 改為 z，拿掉 o.p，第一句報 Group By statement mismatch，第二句成功。寫成 GROUP BY it.id 也一樣。兩種輸出名稱都唯一，沒有位置參照。這裡檢查的是 logq 現有的分組鍵別名擴充，不推廣到一般 SELECT 同層別名。

**原因。** grouping.rs:33 的 GroupKey.select_alias 只容許一個名字。resolve_keys:242–280 以 item.or_else(...find...) 留下其中一個，look_up:472–477 只能看到留下的名字。當 p 消失，下個 tier 用 o.p 的末段補上，查詢仍然成功。ProjectionId 在其後無法還原已丟失的關係。tests/planner_metamorphic/binding.rs:46 起有排列測試，但沒有一鍵多別名再被第三欄引用的組合。跨管線相同比對也抓不到共用 planner 的錯值。

## 證據與執行

[第二輪 harness](../scripts/review_harness.py) 只用 Python 標準庫，每類失敗只印首例。下表為基準結果。另見 [Fable 5.5 交接指令](fable-5.5-prompt.md)。從專案根目錄執行以下命令。

```sh
cargo build --locked --all-features --bin logq
python3 scripts/review_harness.py target/debug/logq
python3 scripts/architecture_harness.py
```

原有 64/64 通過。新增測試在 debug CLI 上 86/122 通過，退出碼 1 是預期紅燈。每組排列測試為 6 種排列 × 檔案或 stdin × threads 1 或 4。比較固定期望值、鍵序及列序。執行參數不保證小資料真的啟用平行路徑。

| 組別 | 通過 | 意義 |
|---|---:|---|
| implied | 12/24 | 其餘成功退出但值錯 |
| missing、qualified | 各 12/24 | 其餘誤拒 |
| explicit | 24/24 | 明確鍵名優先 |
| invalid、join、prefix、limit | 各 4/4 | 未綁定名稱應拒絕、LEFT JOIN 補空、壞行前兩筆及行號、LIMIT 2 不讀出尾錯 |
| startup | 10/10 | 三檔兩執行緒聚合，10 秒逾時，sum=6、count=3 |

未跑完整 Cargo、Lean、DuckDB fuzz 或效能基準。啟動測試只是排程取樣。沒有把原有 64 項和新矩陣相加當作獨立缺陷數。

## 歷史回查

以 git log --no-merges --format=%s 28005be 掃描 837 筆，忽略大小寫匹配 ^fix[( :] 得 100 筆。下表為標題正規表示式命中數，可重疊，含非核心修復，僅作定位。依提交內容與本次重現判斷優先序。

| 搜尋式 | 筆數 | 代表紀錄與判斷 |
|---|---:|---|
| group by 或 having 或 order by 或 alias 或 qualifi | 20 | 5042cb2 同一式多份輸出丟欄、8251fb2 名字搶先於鍵、a10f165 排序應讀原鍵、19437df 子句優先序。本次再見一鍵多名被壓成一名，值得修表示法。 |
| 單字 join | 10 | c48ae00 限定作用域、d3a94db 多路 LEFT 別名、85ed0a1 未匹配補空。SQL 作用域與平面輸出欄名分開測。 |
| error 或 prefix | 15 | 776f21e 首錯、d9bce25 JSONL、28eebe5 固定格式。批次在錯誤前有合法列，錯誤不可越過這些列，也不能穿過 LIMIT。 |
| spill 或 budget 或 max-memory 或 deadlock 或單字開頭 hang 或 wake | 15 | 60d777b 下一批、ba423ce 喚醒、34a1918 上游持款、5f96466 啟動者等待。歸還預算與能否前進是不同性質。 |

## 執行順序與退出條件

1. **先提交紅燈測試。** 在 planner_metamorphic/binding.rs 新增獨立 Rust 測試並註冊 scripts/architecture_harness.py。對每種排列用 fixture 算出答案，不把第一個排列當真值。涵蓋上方三類失敗、explicit 與無效名稱。新增三個不同別名、複合鍵、大小寫等價函式、限定路徑與明確 GROUP BY alias 的案例。確認原版確實失敗。
2. **修分組區塊的表示法。** 分離「GROUP BY 引用了哪個 SELECT 項目」與「此 KeyId 可由哪些別名引用」。在既有 binder 建一次別名到候選 KeyId 的關係，用既有 scoped 等價規則，去除同一 ID 重複命中。保留來源位置供現有衝突規則使用。先測同一名字指向不同鍵、同式重複鍵、輸入遮蔽、volatile、GROUP AS，再決定相容行為。避免用 HashMap 遍歷順序解歧義、對 AST 做第二次替換或在 executor 猜名字。保留 Clause::tiers、Projection 的同名覆蓋和位置規則。比較寬 SELECT 規劃成本，避免複製整棵 AST。驗收 122/122、原 64 項全綠及新增 Rust 契約。移除任一合法別名的變異必須被測試抓到。
3. **獨立補進度模型。** 5f96466 說明啟動者死結發生在未提交的嘗試，現版已用 claim_first 與 Worker 分離。擴充 progress_tests.rs 的串流模型，加入 Files、預領、worker 延遲啟動、首錯及取消。窮舉小視窗與三檔兩 worker，檢查無重領、正常結束不漏領、取消可退出。用故意讓啟動者等待的模型變體證明測試會抓死結。若全綠，保留 production 協定。
4. **條件式後續。** JOIN 加入三表、同名欄、缺欄與 NULL、左右未匹配、spill 對照，分別驗證 qualified、bare、star。錯誤前綴擴至固定格式、跨 batch、兩個不同錯誤及 LIMIT 邊界。只有重現跨實作歧異，才抽共用的欄位來源映射或有序批次與尾錯傳遞協定。保留原有公開語意，未見反例就停在測試。不要順手改寫整個 set-op、scan、JOIN 或輸出層。

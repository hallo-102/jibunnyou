# 第5段階 最終レビューとNAS反映手順

## 対象

- 本番基準 `4f2590668e8d38b0fe5872f15c93d96c31cf3c5f`
- 反映対象コミット `0adc0f2f74a8cb9dd960d5e3dfaeedb0ed898f79`
- 旧ローカルレビューコミット `4195f3923dfd70034c7477dcde631b7d427e1076` は開発履歴であり、反映対象には使用しません。ローカルのレビューGitバンドルにはこの旧コミットを収録しています。
- レビュー用参照 `codex/nas-phase5-health-review`
- 配置対象 `nas_agent/backend.py`、`nas_agent/report.py`、`nas_agent/README.md`、`tests/test_phase5_health.py`
- Linux試験 [Web版Codexの試験タスク](https://chatgpt.com/codex/tasks/task_e_6b1871026800832cbfbec5365f55cf4a)
- 反映スクリプトのSHA-256 `cda0aa77e99251e24298c56c3c88b4418ef3d4cbdf2cdac83fa1beb3f5bc7a7e`

試験Aの17件と試験Bの9件がLinuxで合格し、レビュー用参照から固定SHAを取得できることを確認してから、統括判断とNAS管理者承認へ進みます。

## 反映

NAS管理者が、従来使っているNAS側の管理経路へ `nas-phase5-release.sh` を配置します。スクリプトを置いたディレクトリで以下を実行します。管理者は、既存の管理手順でworker設定が指す `policy.json` の `approved_commits` にレビュー済み新SHAを登録してから、事前照合に進みます。更新は承認済みSHAの追加に限定し、承認済みリクエストの台帳を保持します。事前照合はレビュー参照を取得するためにローカルGitのオブジェクトと `FETCH_HEAD` を更新します。

```bash
# 転送した反映スクリプトがレビュー対象と一致することを確認する。
printf '%s\n' 'cda0aa77e99251e24298c56c3c88b4418ef3d4cbdf2cdac83fa1beb3f5bc7a7e  nas-phase5-release.sh' | sha256sum -c -
bash -n ./nas-phase5-release.sh

# HEAD、poller/worker設定、approved_commits、配布4ファイルのSHA-256と稼働中ジョブを照合する。
sudo bash ./nas-phase5-release.sh preflight

# 上の確認が成功し、統括判断と既存NAS管理者承認を得た場合に反映する。
sudo bash ./nas-phase5-release.sh deploy 0adc0f2f74a8cb9dd960d5e3dfaeedb0ed898f79
```

反映時は、既存poller・workerを停止した状態で設定、ポリシー、両状態領域、spool、実機unitの表示、変更前のコード属性を私有バックアップへ保存します。既存unit・drop-inを使って再起動し、古いリポジトリ内のunitはコピーしません。最後に表示される `Backup:` の値を控えます。サービス起動の確認と、新規healthcheckの受入はそれぞれ行います。このリリーススクリプトは本番NASで未実行です。管理者は実機へ転送後、反映前に `bash -n ./nas-phase5-release.sh` と事前照合を行います。

## ロールバック

失敗時の自動復旧で元のSHAとサービス状態が戻ったことを確認します。反映成功後の受入異常などで手動復旧が必要な場合は、同じNAS管理端末で `Backup:` の絶対パスを入力します。

```bash
# 今回のバックアップのコミット記録を照合し、旧コードと両設定をセットで戻す。
read -r -p 'Backup に表示された絶対パス: ' backup
sudo bash ./nas-phase5-release.sh rollback "$backup"
```

手動復旧は旧コードSHAと両 `agent_commit` を戻します。復旧までに追加された承認台帳とspoolの内容は引き継ぎます。`approved_commits` に追加した新SHAの扱いは、NAS管理者が現在の申請・承認を確認したうえで既存管理手順で決定します。復旧後に旧版のhealthcheckを新規IDで確認します。

## 受入とHDD調査

1. 反映後に新規IDで `healthcheck` を申請します。NAS側で個別承認し、GitHubの同じ状態コメントを再取得します。`SUCCEEDED` に加え、論理CPU数、1分ロードアベレージ、総・利用可能メモリ、状態領域の総・空き容量を照合します。
2. ユーザーによるWindows停止を確認した**後**に、別の新規IDで `checkpoint_smoke` を申請します。Windowsと独立した既存NAS管理経路で個別承認し、成功後にMUSEのSFTP 2222で直接回収して `SHA256SUMS` を照合します。
3. ユーザーによるWindows起動後、トンネルhealthと両Web経路の既存identity、停止中ジョブの記録の再取得を確認します。
4. HDD P0-1は反映済み・合格です。P0-2では管理者が `jra-loop-observer` の動作主体、起動元、実行ファイルと版、snapshotの出力先、更新頻度を読み取りで確認します。両HDDのSTANDBYと承認済み新規ジョブによる復帰は、HDD改善全体の最終受入で確認します。

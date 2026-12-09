# UGREEN DH4300 Plus / UGOS — P0-2 実機手順

対象は Issue #94（`nas-hdd-p02-observer-staging`）。判定は「開発工程合格・ステージング準備承認・本番反映保留」。この手順の作成時点では実機未接続。試験は管理者承認済みの分離 UGOS 機で行う。本番機しか用意できない場合、隔離領域・再起動試験の実施可否を別途管理者と統括が判断するまで保留する。

## 記録で確定した構成

| 根拠 | 内容 |
| --- | --- |
| #94 の対象機指定 | UGREEN DH4300 Plus / UGOS。実機ビルドと起動管理方式は要確認 |
| #92 の実機調査と保全記録 | コンテナ `jra-loop-observer-loop-observer-1`、イメージ `keiba-yosou-2026:arm64`。`/volume1/docker/jra_continuous_improvement/deploy/loop-monitor.compose.yaml` と同ツリーの `desktop_monitor/` を使用。モデル側 `/volume1/docker/keiba_yosou_2026_nas` を `/workspace` に RO バインドし、ホストの `data/output/continuous_improvement/live` を `/observations` に RW バインド |
| PR #93 固定版 | `866f79651d87aabee7a82193e4f505d9af811f94`。`--require-tmpfs` がコンテナの実マウントを検査。5秒待機、新規名、tmp → rename、36件保持。連続同文エラーは初回＋60秒間隔。同一プロセス内の抑制であり起動失敗には適用されない |
| 保全 Compose | `restart: unless-stopped`、128 MiB 上限、`json-file`（5m × 2）。明示的な `user:` 指定なし。実効 UID/GID やホストへの ID マッピングは要確認 |
| #92 と固定版 `state.py` | 36,055 bytes は実測の一例。Windows は UNC 上で名前順の最新 JSON を取得。当日分の `snapshot_published_at` が欠損・不正または経過 >90秒なら観測停止（90秒ちょうどは許容）。空一覧・日付不一致では上流への直接読みに戻る |
| #92 統括レビュー | 模擬試験で永続経路の操作数は 120→0、エラー・復旧時 122→10。物理 HDD の測定は別途行う。`loop.checked_at` の変化原因は本番反映の必須条件外 |

参照 [Issue #94](https://github.com/hallo-102/jibunnyou/issues/94) · [Issue #92](https://github.com/hallo-102/jibunnyou/issues/92) · [統括レビュー](https://github.com/hallo-102/jibunnyou/issues/92#issuecomment-7566361016) · [PR #93](https://github.com/hallo-102/jibunnyou/pull/93) · [保全記録](../PRESERVATION.md)

## 管理者確認パッケージ

以下を一件の回答で返す。採取は管理者が既存の権限で実施し、結果は必要な値・可否だけを共有する。ホスト名、UNC の機密部分、アカウント名は伏せる。環境変数一覧、認証情報、SMB 設定全文、JSON 本文、無加工のログは添付しない。ACL／利用者の確認には管理 UI の表示も使う。コマンド未搭載・権限不足は「未確認」と記録する。ここでのコマンドは参照専用で、マウントや権限の変更は別工程。

### 1. UGOS、起動管理、実効コンテナ設定

UGOS の製品名・ビルドは UGOS のシステム情報画面で確認。管理 UI の Docker プロジェクト自動起動、タスク・起動フックの有無、起動時のストレージ／SMB／Docker の順序、再起動・OS 更新後の設定永続性を回答する。既存の起動タスクは名称・所有者・起動条件だけを記録し、内容や引数は転記しない。

```sh
uname -sr
ps -p 1 -o comm=
command -v systemctl docker findmnt mountpoint stat getfacl lsof fuser smbstatus testparm lsblk
docker version --format '{{.Server.Version}}'
docker compose version
if command -v systemctl >/dev/null 2>&1 && [ "$(ps -p 1 -o comm=)" = systemd ]; then
  systemctl list-unit-files --type=service --no-pager |
    awk '$1 ~ /docker|containerd|smb|samba|observer/ {print $1,$2}'
fi
obs=jra-loop-observer-loop-observer-1
docker inspect --format 'image={{.Image}} project={{index .Config.Labels "com.docker.compose.project"}} service={{index .Config.Labels "com.docker.compose.service"}} files={{index .Config.Labels "com.docker.compose.project.config_files"}} workdir={{index .Config.Labels "com.docker.compose.project.working_dir"}} user={{.Config.User}} restart={{.HostConfig.RestartPolicy.Name}} log={{.HostConfig.LogConfig.Type}} mem={{.HostConfig.Memory}} userns={{.HostConfig.UsernsMode}} pid={{.State.Pid}}' "$obs"
docker inspect --format '{{range .Mounts}}{{println .Source .Destination .RW .Propagation}}{{end}}' "$obs"
docker top "$obs" -eo pid,uid,gid,comm
```

`docker top` の Python 行のホスト PID を管理者ローカルで `publisher_pid` に代入する。`Uid/Gid` の2番目が実効値。名前空間のマップからコンテナ側 ID とホスト側 ID を対応付ける。init の PID で代用しない。

```sh
case "$publisher_pid" in ''|*[!0-9]*) echo 'publisher PID required';; *)
  awk '/^(Uid|Gid|Groups):/ {print}' "/proc/$publisher_pid/status"
  cat "/proc/$publisher_pid/uid_map" "/proc/$publisher_pid/gid_map"
;; esac
```

### 2. 共有・マウント・利用者・容量

```sh
live=/volume1/docker/keiba_yosou_2026_nas/data/output/continuous_improvement/live
findmnt -T "$live" -o TARGET,SOURCE,FSTYPE,OPTIONS
findmnt --mountpoint "$live" -o TARGET,FSTYPE,OPTIONS
stat -c '%a %u %g %F %n' "$live" "$(dirname "$live")"
command -v getfacl >/dev/null 2>&1 && getfacl -n -p "$live" "$(dirname "$live")"
command -v lsof >/dev/null 2>&1 && lsof -nP +d "$live"
if command -v testparm >/dev/null 2>&1; then
  testparm -s --section-name=docker --parameter-name=path
  testparm -s --section-name=docker --parameter-name='read only'
fi
find "$live" -maxdepth 1 -type f -name 'snapshot_*.json' -exec stat -c '%s' {} + |
  awk 'BEGIN {n=0;m=0} /^[0-9]+$/ {n++;if($1>m)m=$1} END {print "count="n,"max_bytes="m}'
awk '/^(MemAvailable|SwapTotal|SwapFree):/ {print}' /proc/meminfo
awk 'NR>1 {print $2,$3,$4,$5}' /proc/swaps
date -u +%FT%TZ
awk '/^pswp(in|out) / {print}' /proc/vmstat
sleep 60
date -u +%FT%TZ
awk '/^pswp(in|out) / {print}' /proc/vmstat
lsblk -o NAME,TYPE,PKNAME,ROTA,SIZE
```

- UGOS の共有画面で実共有名・実ディレクトリ・読取グループ・ACL 継承を確認する。共有名が `docker` と異なる場合は実共有名で調べる。共有設定の永続性、Samba と Docker のマウント可視性も回答する。
- 必要なら既存 `smbstatus --locks` を管理画面または端末で確認し、共有利用者の役割と競合の有無だけを報告する。ロック・`lsof` に出ない定期利用者も、タスク設定と運用担当から棚卸しする。`live` の全読取／書込経路（バックアップ・索引作成を含む）、同じ UNC の切替影響、ステージング共有への割当を回答する。
- Windows では既存権限のまま、管理者がローカルで指定した `$liveUnc` に対し `Get-ChildItem -LiteralPath $liveUnc -Filter 'snapshot_*.json' -File | Measure-Object` と `[DateTimeOffset]::UtcNow.ToString('o')` を実行し、SMB 列挙の可否と NAS との時刻差を記録する。
- スナップショットサイズは負荷の異なる時間帯で繰り返し、測定窓・件数・最大値・既知のピークを記録する。見かけの最大値で上限を保証できない場合は代表的な大きい入力の隔離フィクスチャを使って検証する。
- `noswap` の可否はまず UGOS ビルド／カーネルの資料で確認する。カーネルリリース文字列だけで確定しない。最終判定は後述する隔離 tmpfs の初回マウント。`pswpin/out` の差、スワップの種別と物理 HDD との対応を回答する。
- 最終回答欄は「UGOS ビルド／起動所有者・トリガー・依存関係／Compose プロジェクト・ファイル順／コンテナ・ホスト UID/GID／共有と ACL／利用者とライター／最大 bytes・測定窓／noswap と swap 差分／HDD 対応／隔離機と保守枠／未確認事項」。共有・起動所有者・実行権限・容量の前提が残る間は本番承認を保留する。

## 隔離 UGOS ステージング

別 UGOS 機に管理 UI から専用 SMB 共有を作る。非本番 Windows クライアントまたは別プロセスで専用 UNC を使い、実際の監視設定は変更しない。既存と同系統の ACL・SMB クライアント設定を再現する。イメージは承認済みの同一 ID を隔離機へ事前搬入し、ローカルで確認する。以下の `stage` はシンボリックリンクのない新規専用共有ルート、`code` は固定版の `jra_loop_observer` の独立コピー。どちらも本番マウントを指さないことを管理者が確認する。

```sh
: "$"+"{stage:?専用共有ルートを指定}" "$"+"{code:?隔離コードコピーを指定}"
[ -d "$stage" ] && [ -f "$code/desktop_monitor/publisher.py" ] || exit 1
[ "$(realpath "$stage")" = "$stage" ] && [ "$(realpath "$code")" = "$code" ] || exit 1
out="$stage/data/output/continuous_improvement/live"
mkdir -p "$out"
printf '%s\n' '{"staging":true}' > "$(dirname "$out")/status.json"
findmnt -T "$out" -o TARGET,SOURCE,FSTYPE
if findmnt -rn --mountpoint "$out" >/dev/null; then exit 1; fi
```

1. 管理者確認の値を使い `stage_uid` / `stage_gid` にコンテナ側 ID、`host_uid` / `host_gid` にホスト側 ID を設定する。`size_bytes` は最大スナップショットのブロック切り上げ × 37（36＋書込中1）にメタデータと測定ピーク超過の余裕を加え、隔離機の空き RAM・cgroup 上限・inode 余裕内で決める。失敗した `.tmp` が残る場合も容量監視の対象。決定式、入力値、上限、空き領域を記録する。
2. ディスクを向いた状態で起動拒否を確認する。以下の関数を定義し、`run_stage jra-p02-refusal` を一度だけ実行。`docker wait jra-p02-refusal` の標準出力が非ゼロのコンテナ終了コードを示し、`docker logs --tail 12 jra-p02-refusal` に `Snapshot output requires a tmpfs mount` があり、ディスク側に新しい `snapshot_*.json` / `.tmp` がないことを確認。試験コンテナのみ `docker rm jra-p02-refusal` する。

```sh
run_stage() {
  docker run -d --pull=never --name "$1" --restart=no --network=none \
    --init --user "$stage_uid:$stage_gid" --memory=128m --cpus=0.15 \
    --log-driver=json-file --log-opt max-size=5m --log-opt max-file=2 \
    -e TZ=Asia/Tokyo -e PYTHONPATH=/opt/jra-loop -e PYTHONUNBUFFERED=1 \
    --mount "type=bind,src=$stage,dst=/workspace,readonly" \
    --mount "type=bind,src=$code,dst=/opt/jra-loop,readonly" \
    --mount "type=bind,src=$out,dst=/observations" \
    --workdir /opt/jra-loop --entrypoint python keiba-yosou-2026:arm64 \
    -m desktop_monitor.publisher --require-tmpfs
}
```

3. 管理者権限で `mount_opts="size=$size_bytes,uid=$host_uid,gid=$host_gid,mode=0755,nodev,nosuid,noexec"` を設定し、初回に `mount -t tmpfs -o "$mount_opts,noswap" tmpfs "$out"` を試す。失敗時は既存マウントとエラー原因を確認する。`noswap` 未対応と確認した場合に限り、スワップ活動を評価して承認された条件で `mount -t tmpfs -o "$mount_opts" tmpfs "$out"` を選択する。`findmnt -n --mountpoint "$out" -o TARGET,FSTYPE,OPTIONS` が正確な tmpfs を示すこと、`df -Pk "$out"; df -Pi "$out"` で容量と inode を確認する。必要な共有 ACL は UGOS の検証済み手順で tmpfs 上に再適用する。
4. `run_stage jra-p02-stage` で新規作成。`docker exec jra-p02-stage awk '$5 == "/observations" {print}' /proc/self/mountinfo` が tmpfs を示し、ホストから `ls -1 "$out"/snapshot_*.json` と `stat -c '%s %u %g %a %n' "$out"/snapshot_*.json` で完全な新規 JSON が生成されることを確認。
5. Windows SMB の同じセッションで一覧と取得を繰り返す。通常のキャッシュと監視更新間隔を維持し、境界付近では下記のように数秒毎に観測する。NAS で確認した複数の新規ファイル名について、発行時刻と Windows で最初に一覧に現れ JSON を取得できた UTC 時刻を対にする。新規名が90秒以内に見え、定常時の最新ファイルの実測 age が `0..90` 秒で、有効な UTF-8 JSON であること。時刻差・取得失敗・最悪遅延を記録する。初回接続だけで合格にしない。

```powershell
$files = @(Get-ChildItem -LiteralPath $stageLiveUnc -Filter 'snapshot_*.json' -File |
    Sort-Object Name)
if ($files.Count) {
    $last = $files[-1]
    $json = Get-Content -LiteralPath $last.FullName -Raw -Encoding UTF8 | ConvertFrom-Json
    $published = [DateTimeOffset]::Parse($json.snapshot_published_at)
    $now = [DateTimeOffset]::UtcNow
    [pscustomobject]@{ Name=$last.Name; Day=$json.day; Stage=$json.loop.staging
        Published=$published.ToString('o'); Retrieved=$now.ToString('o')
        AgeSeconds=($now-$published).TotalSeconds; Count=$files.Count }
}
```

6. 別の Windows Python プロセスで固定版 `desktop_monitor.state.collect` を実行する。`$stageRootUnc` は `data` の親の専用 UNC、カレントディレクトリは固定版コードコピー。下記を定常時、停止後90秒以内、90秒超、再開後に実行する。24時（JST）をまたがない窓で行い、ステージング用フラグを確認する。

```powershell
python -c "from datetime import datetime; from desktop_monitor.state import collect,JST; import sys; d=collect(sys.argv[1],datetime.now(JST).strftime('%Y%m%d')); print(d.get('snapshot_published_at'),d['loop'].get('staging'))" "$stageRootUnc"
```

   `docker stop jra-p02-stage` で停止し、既存の当日スナップショットを保持する。最新時刻を起点に >90 秒で `OSError`（観測停止）を確認。`docker start jra-p02-stage` で新しい名前の取得と異常解除を確認する。この再開はマウントを維持した場合に限る。空・日付不一致の直接読みで `snapshot_published_at` が空なら観測未確立として扱う。
7. 新規発行を37件以上確認し、ホストの確定 JSON が最新36件で最初の名前が消えることを確認。正確な一覧を比較する際は試験コンテナを停止してその場で採取し、SMB キャッシュの収束後に同じ名前集合を照合する。書込中を除く残留 `.tmp`、メモリ、容量、inode、再起動回数（`docker inspect --format '{{.RestartCount}}' jra-p02-stage`）も記録する。
8. 別の空の試験マウントを小容量に設定するか専用の充填ファイルを置き、容量不足で発行時刻が止まり、Windows の観測停止判定と `monitor_observation_failed` が出ることを確認する。試験用充填だけを取り除くか新しい十分な tmpfs へ切り替えて再作成し、復旧を確認。ディスクへのフォールバック発行は不可。
9. 下記の起動順を隔離機で検証する。停止中の試験コンテナを保持したまま tmpfs なしで起動ゲートを試し、Docker からの自動再起動も発行も発生しないことを確認。tmpfs 準備後に再作成し、ID が変わり、双方の mountinfo と Windows の最初の fresh JSON が一致することを確認。承認された隔離機の再起動でも同じ証拠を採る。マウント失敗テストの確認は一回で十分。
10. 記録は機種・ビルド・UTC・SHA・使用した方式・各手順の期待／実測／合否・最大 SMB 遅延・再起動回数・残件を一つにまとめる。終了時はゲートを停止し、試験コンテナのみ停止・削除後、参照が消えたことを確認して通常の `umount "$out"`。使用中なら中断して利用者を調べる。

## UGOS 起動順と再作成

起動の所有者は一つにする。対象サービスの Docker 再起動ポリシーを `restart: "no"` にするローカル Compose override を用意し、UGOS Docker プロジェクト側の自動起動・定期再適用からこのサービスを外す。管理 UI がサービス単位で分離できない場合は、既存プロジェクトへの影響を評価し、専用の起動管理方法が整うまで本番切替を止める。ほかのサービスや Docker デーモン全体の起動設定は維持する。

```yaml
services:
  loop-observer:
    restart: "no"
```

- UGOS 管理機能に永続的な起動タスクと依存確認がある場合は、その管理タスクで実行する。PID 1 が systemd で、UGOS がローカル unit の永続化をサポートする場合は追加の `Type=oneshot` unit を候補とする。実測で確認したストレージ／Docker unit に `After=` を置き、必要な依存を `Requires=` 等で指定する。`After=` だけに頼らず、実際のボリューム・Docker 応答を確認する。UGOS の既存 unit は編集しない。どちらも未確認・非対応なら管理者手動ゲートとし、無人再起動の要件がある本番への反映は保留する。
- ゲートは排他実行し、(1) 期待する UGOS ボリュームが実際にマウントされている、対象パスが想定した実パスである、(2) Docker が応答する、(3) 対象パスに既承認のオプションで tmpfs を準備し、完全一致のマウント・容量・権限を確認、(4) 対象サービスだけを再作成・起動、(5) コンテナと SMB の両方で確認、の順に進む。既存マウントが異種・異容量・異権限なら停止して調査する。Docker や共有の準備待ちは例として5秒間隔で最大120秒。確認失敗は一件の運用アラートとして扱い、際限のない再実行は設定しない。UGOS 側から監視されるべきものはゲート失敗と fresh JSON の欠落。
- 旧コンテナが残る移行時は確認済みの対象 ID に限って `docker update --restart=no "$observer_id"` を実行する。これは既存インスタンスの再起動を抑止する。以後は毎回同じ override を使い、確認済み Compose プロジェクト・ファイル順・作業ディレクトリで `up -d --no-deps --force-recreate loop-observer` を実行する。マウント前に作成されたコンテナにはその古いバインドが残り得る。`docker start` や `restart` で済ませず、停止後にマウントを確認して再作成する。
- 次の例はマウント準備後に呼ぶゲートの最終部分。`observer_compose` に実機で確認した全オプション（プロジェクト、作業ディレクトリ、全ファイルを実順、最後に override）を設定する。UGOS タスクに登録する実装では確認済みの全前段を含める。

```sh
observer_compose() {
  docker compose --project-directory "$project_workdir" -p "$project_name" \
    -f "$compose_file" -f "$restart_override" "$@"
}
start_observer() (
  set -eu
  [ "$(findmnt -rn --mountpoint "$live" -o FSTYPE)" = tmpfs ]
  docker info --format '{{.ServerVersion}}' >/dev/null
  observer_compose config -q
  observer_compose up -d --no-deps --force-recreate loop-observer
  observer_id=$(observer_compose ps -q loop-observer)
  if [ -z "$observer_id" ] ||
     [ "$(docker inspect --format '{{.HostConfig.RestartPolicy.Name}}' "$observer_id")" != no ] ||
     ! docker exec "$observer_id" awk '$5=="/observations" && $0 ~ / - tmpfs / {ok=1} END {exit !ok}' /proc/self/mountinfo; then
    observer_compose stop loop-observer
    return 1
  fi
)
```

Docker から見た tmpfs を確認した後、ゲート起動時刻以後の初回発行と Windows の取得を記録する。SMB が以前のディレクトリを見続ける場合は stage で確認した共有側の再接続／可視化手順を使う。既存 SMB 全体を巻き込む操作が必要なら影響範囲と承認を確認する。ファイル欠落・異常終了時は診断後に管理者が同じゲートから再試行する。

## 本番切替とロールバック（別承認後の管理者手順）

前提は隔離試験の全項目合格、UGOS の起動管理と共有可視性の証拠、実機管理者と統括の本番承認、保守枠と復旧責任者。承認後に限り次を実行する。

1. 調査記録の Compose ファイル群・プロジェクト、稼働イメージ ID、publisher と起動設定を権限を維持して退避し、ローカルでチェックサムを記録する。下記の物理 I/O の変更前窓を採取する。`live` が想定した既存ディレクトリでマウントポイントではなく、他のライターがないことを再確認。監視担当と切替中の表示、既存ファイルの退避不要（下層に保全）、共有利用者への影響を確認する。
2. 旧自動起動を対象サービスから外し、既存インスタンスを `restart=no` に変更して、同じプロジェクトの `observer_compose stop loop-observer` 相当で対象のみ停止。保全した旧設定の起動主体を記録する。元の `live` にステージング手順3と同じ `mount -t tmpfs` の形式で tmpfs を重ねる（マウント先は `$live`）。所有者・サイズ・`noswap`・ACL は確認済みの値を使う。元ディレクトリはマウント下に保全される。マウント失敗なら停止状態を維持し、承認済み旧版への復旧を開始する。
3. 固定版の publisher と Compose のみ配置し、ローカル override と確認済みの起動ゲートを有効にする。起動前に UGOS 管理 UI から対象への競合起動がないことを確認。ゲートで対象だけ再作成し、ホスト／コンテナ両側の tmpfs、再起動ポリシー、Windows SMB でゲート実行時刻より新しい当日 JSON と鮮度を確認する。
4. 初回発行前、一覧が空の場合、JST 日付が切り替わった場合の直接読取は起動成功の証拠に使わない。切替・復旧直後は Windows の最新ファイル名と発行時刻が切替後であることを確認する。古いタイムスタンプや未来時刻は時刻・キャッシュ・共有の調査対象。SSH 上のコンテナ `running` だけで完了としない。
5. 同条件の変更後 I/O を採取。再起動が別途承認された場合は UGOS の起動順と最初の fresh JSON を確認する。tmpfs 満杯・inode 枯渇・メモリ圧迫・マウント異常は `df -Pk "$live"`、`df -Pi "$live"`、限定したコンテナ状態、最終発行時刻で診断する。容量が不足したらゲートと対象を停止して適正容量の tmpfs を準備し直し、再作成するか旧版へ戻す。正常な発行が途切れた間も既存の監視と通知を維持する。

ロールバック。

1. 新しい起動フックを無効化し、自動起動の競合がないことを確認。新しい明示構成のまま `observer_compose stop loop-observer`。試験環境で確認した方法で残る参照を調べ、安全に通常の `umount "$live"` を実施する。必要に応じ `fuser -m "$live"` や `lsof -nP +d "$live"` で調査する。使用中なら承認された利用者の解放を待つ。lazy/force unmount と既存ファイル削除は行わない。
2. `findmnt --mountpoint "$live"` が該当なし、`findmnt -T "$live"` が元の UGOS ボリュームを示し、保全ファイルが見えることを確認。バックアップの旧 publisher と Compose ファイル群・元の起動設定を復元し、ローカル override を外す。確認済みの元の Compose プロジェクト・ファイル指定で `up -d --no-deps --force-recreate loop-observer`。マウント前後の両方向でコンテナを再作成する。
3. ディスク側に復旧開始時刻以後の新規 JSON が5秒周期で発行され、Windows から新しい名前を取得して観測の異常が解除されることを確認する。下層の古いファイルだけが見える過渡状態は復旧完了に数えない。起動所有者、元の再起動ポリシー、ロールバック理由と時刻を記録する。

## 実機の物理 I/O 測定

承認済みの同一 UGOS 機・同一ディスクで実施する。`findmnt -T "$live"` のソースと `lsblk -o NAME,TYPE,PKNAME,ROTA,SIZE`、必要に応じ `cat /proc/mdstat`、`/sys/class/block/<論理デバイス>/slaves` をたどり、観測対象の物理 HDD を確定する。Docker のデータルート（`docker info --format '{{.DockerRootDir}}'`）と swap も同じ経路で対応付ける。パーティション・RAID・device mapper と物理ディスクを重複加算しない。

- 本番反映承認後に旧／新で同じ Windows ポーリング、同じ上流負荷、同じ測定窓（例 15分×各3回）、同じ観測点を使う。起動直後・切替の writeback を除く同じウォームアップ時間を設ける。RAID 同期、バックアップ、索引、予想処理、他 SMB トラフィックなどは開始・終了時に記録し、条件が一致しない窓を明示する。隔離機で比較する場合も同じフィクスチャ・コンテナ条件で旧版の専用ディスク出力と新版の専用 tmpfs を交互に発行し、同時に動かさない。
- NAS 上には採取ファイルを書かず端末出力を管理端末へ保存する。`disks` に確定したディスクのカーネル名を空白区切りで設定。3分以上の保持周期を含む窓を使い、途中で再起動・デバイス交換・カウンタ巻き戻りが起きた窓は再採取する。

```sh
sample_disk() {
  date -u +%FT%TZ
  awk '{print "uptime_s=" $1}' /proc/uptime
  awk -v names="$disks" '
    BEGIN {n=split(names,a," "); for(i=1;i<=n;i++) wanted[a[i]]=1}
    $3 in wanted {printf "%s reads=%s sectors_read=%s writes=%s sectors_written=%s io_ms=%s\n",
                  $3,$4,$6,$8,$10,$13}
  ' /proc/diskstats
  awk '/^pswp(in|out) / {print}' /proc/vmstat
}
sample_disk
sleep 900
sample_disk
```

- 各 HDD の `Δsectors_written × 512` を bytes、経過分で割って bytes/min とする（Linux diskstats の sector は512 bytes）。読み取りも同様に算出し、`Δwrites`・swap 差・測定時の平均発行数と合わせて報告する。全 HDD 合計と HDD 別、各窓・中央値、`(旧 rate − 新 rate) / 旧 rate × 100` を記録する。旧 rate がゼロなら差分のみ。書込カウンタは他プロセスを含むため、全体差を observer 単独の削減量に帰属させない。#92 の操作数削減率と別に報告する。
- STANDBY を評価するなら、管理者が実機で非起床動作を確認した UGOS の表示・測定方法を使い、その方法と両 HDD の状態遷移・待機時間を記録する。その手段がない場合は未測定とする。I/O 窓で休止を強制したり、明示的な flush を行ったりしない。

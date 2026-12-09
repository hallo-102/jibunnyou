# jra-loop-observer 稼働コードの保全

NAS実機で稼働中のコードを、HDD最適化 P0-2（Issue #92）の調査・改善のためにそのまま保全したもの。変更は加えていない。

- 取得日: 2026-12-09（NAS管理者が実機からコピー）
- 稼働コンテナ: `jra-loop-observer-loop-observer-1`（イメージ `keiba-yosou-2026:arm64`）
- 実機の所在:
  - `desktop_monitor/` ← `/volume1/docker/jra_continuous_improvement/desktop_monitor/`
  - `deploy/loop-monitor.compose.yaml` ← `/volume1/docker/jra_continuous_improvement/deploy/loop-monitor.compose.yaml`

## SHA-256（取得時点）
- `desktop_monitor/__init__.py`: 457421ea90cefcb19b16e2167502aa1f3102f39a5a467a97ac056ac68242e36e
- `desktop_monitor/publisher.py`: e33503c783e97877f451e36b5efbcc44bdd47c33a321c30a7f61cca8c26e4637
- `desktop_monitor/state.py`: 66ed51f109b728011675e02d3a6b3d84a2fedcd29a1b27652573aad47c419f94
- `deploy/loop-monitor.compose.yaml`: f74c982fdcd9a5b5cb483d22841ebe5769898096ca0ff752d2bd82e4add1317d

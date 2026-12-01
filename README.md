# OrderFlow Board — Vercel 版

ローカル版（`~/workspace/orderflow-app/`）を Vercel にデプロイできる構成に
再構成したもの。画面・指標・ゾーン判定ロジックはローカル版と同一。

## 構成

```
index.html          静的フロント（/ で配信。/api/board と /api/stock?t= を相対パスで呼ぶ）
universe.json       銘柄ユニバース（47銘柄・10セクター）のマスター
api/
  board.py          GET /api/board   … 全銘柄ボード（強さスコア順の元データ）
  stock.py          GET /api/stock   … 個別銘柄の確定5分足＋ゾーン Z/S1/R1/R2
  health.py         GET /api/health  … 死活確認
  _lib.py           共有ロジック（Yahoo取得・ATR(14) Wilder・出来高比・ゾーン判定）
  universe.json     関数同梱コピー（_lib.py が最初に探す場所）
vercel.json         関数の maxDuration=60 と universe.json の同梱指定
requirements.txt    コメントのみ（依存ゼロ。Python検出用）
```

## デプロイ

Vercel にこのフォルダをプロジェクトとして読み込むだけ（フレームワーク
プリセットは「Other」、ビルドコマンド無し）。`api/*.py` が Python
サーバーレス関数として自動検出される。

## ローカル版との違い・運用上の注意

- データは Yahoo Finance の無料データで**約15分遅延**。画面上部に常時表示。
- キャッシュは関数インスタンス内のメモリのみ。コールドスタート時は
  全銘柄取得が走る（実測 約7秒、制限60秒に設定済み）。ウォーム時は即時。
- Yahoo に一切届かない場合のみ、赤バッジ明示でデモデータに落ちる。
- 投資助言・売買推奨の文言は含まない。

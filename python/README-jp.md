
# python NGT


## インストール
次のコマンドでpybind11 (ngtpy) の python binding がインストールできます。
```
pip3 install ngt
```
また、ソースコードからもpython bindingsをインストールできます。ただし、python bindingsをインストールする前にNGTライブラリを[README-jp](../README-jp.md#build)にしたがって**必ず**インストールしてください。
```
cd NGT_ROOT/python
pip3 install .
```
PyPIのLinux x86_64用wheelは「ファットホイール」です。AVX-512・AVX2・ポータブルの各ビルドを同梱し、import時にCPUを判定して最適なものを自動的に選択します。Linux用のwheelには、`ngt`・`qbg`コマンドラインツールと、それらが必要とするライブラリも同梱されています。なお、AVX2非対応のCPUでは、ご自身のコンピュータ上で`-march=native`を付けてビルドしたngtpyの方が、ポータブルビルドよりも速い場合があります。

## ドキュメント

[ngtpy (pybind11) リファレンス](README-ngtpy-jp.md)

## サンプルコード

### ngtpy (pybind11)

ngtpy(pybind11)はngt(ctypes)より処理時間を削減できます。特に短時間の検索において効果があります。

```python
  import ngtpy
  import random

  dim = 10
  objects = []
  for i in range(0, 100) :
      vector = random.sample(range(100), dim)
      objects.append(vector)

  query = objects[0]

  ngtpy.create(b"tmp", dim)
  index = ngtpy.Index(b"tmp")
  index.batch_insert(objects)
  index.save()

  result = index.search(query, 3)

  for i, o in enumerate(result) :
      print(str(i) + ": " + str(o[0]) + ", " + str(o[1]))
      object = index.get_object(o[0])
      print(object)
```

ご参考： [sample.py](sample/sample.py).


# mgin s3 插件

S3 兼容对象存储插件（aws-sdk-go-v2，支持 MinIO 等自建服务），提供上传/下载/删除/列举/预签名/分片上传等操作，支持多桶。

## 安装



```bash
go get github.com/maczh/s3
```

### 方式二：显式挂载

```go
app.MGin.UsePlugin("s3", s3.NewS3())
```

> 兼容两种配置定位：`go.config.prefix.s3: go.s3` 或直接内联 `go.s3` 配置段（核心 Use 会自动回退到 `go.<name>`）。

## 配置

在 `go.config.used` 中加入 `s3`，配置范例：

```yaml
go:
  s3:
    endpoint: http://127.0.0.1:9000   #S3兼容服务地址（MinIO等）
    region: us-east-1
    accessKey: minioadmin
    secretKey: minioadmin
    pathStyle: true                   #MinIO等自建服务必须为true
    singleBucket: mybucket            #单桶模式
    # buckets:                        #多桶模式
    #   - name: public
    #     public: true
    #   - name: private
    #     defaultContentType: application/octet-stream
```

## 使用

```go
s := s3.GetS3()
if s != nil {
	b := s.Default()        //默认桶
	b := s.Get("avatar")    //指定桶
	_ = b.Upload(ctx, "users/1.png", data, "image/png")
	data, err := b.DownloadBytes(ctx, "users/1.png")
	url, err := b.Presign(ctx, "users/1.png")
}
```


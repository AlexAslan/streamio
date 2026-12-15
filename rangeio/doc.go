// Package rangeio turns an object that can only be fetched by byte range, such as one in S3, GCS or
// Azure Blob, into an io.ReaderAt that streamio's decoders can read. It groups their many small reads
// into a few large shared blocks; see docs/remote.md.
package rangeio

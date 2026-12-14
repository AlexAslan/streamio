// Package rangeio turns an object that can only be fetched by byte range, such as one in S3, GCS or
// Azure Blob or behind an HTTPS URL, into an io.ReaderAt that streamio's decoders can read.
//
// A decoder asks for many small reads from many goroutines, which is cheap on a local file and
// ruinous over a network. A ReaderAt groups those reads into a few large blocks, shares them between
// goroutines, and fetches each block once.
//
// # Names
//
// A name given to this package, and every error it returns, is a display name such as
// s3://bucket/key or https://host/path. Query strings and user info are never part of one, because
// presigned URLs and SAS tokens carry their signature there; use Redact to build a display name.
//
// # Stability
//
// This package is experimental: it is the first public commitment to remote reads, and its API may
// change in a v0 release if building real adapters shows it needs to.
package rangeio

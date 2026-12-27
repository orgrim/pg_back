// pg_back
//
// Copyright 2011-2021 Nicolas Thauvin and contributors. All rights reserved.
//
// Redistribution and use in source and binary forms, with or without
// modification, are permitted provided that the following conditions
// are met:
//
//  1. Redistributions of source code must retain the above copyright
//     notice, this list of conditions and the following disclaimer.
//  2. Redistributions in binary form must reproduce the above copyright
//     notice, this list of conditions and the following disclaimer in the
//     documentation and/or other materials provided with the distribution.
//
// THIS SOFTWARE IS PROVIDED BY THE AUTHORS ``AS IS'' AND ANY EXPRESS OR
// IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES
// OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED.
// IN NO EVENT SHALL THE AUTHORS OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT,
// INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES
// (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES;
// LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND
// ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
// (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF
// THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.

package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/user"
	"path/filepath"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Backblaze/blazer/b2"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/orgrim/pg_back/internal/config"
	"github.com/orgrim/pg_back/internal/helpers"
	"github.com/orgrim/pg_back/internal/logger"
	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/agent"
	"golang.org/x/crypto/ssh/knownhosts"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
)

// A Repo is a remote service where we can upload files
type Repo interface {
	// Upload a path to the remote naming it target
	Upload(logger *logger.LevelLog, path string, target string) error

	// Download target from the remote and store it into path
	Download(logger *logger.LevelLog, target string, path string) error

	// List remote files starting with a prefix. the prefix can be empty to
	// list all files
	List(logger *logger.LevelLog, prefix string) ([]Item, error)

	// Remove path from the remote
	Remove(path string) error

	// Close cleans up any open resource
	Close() error
}

type Item struct {
	Key     string
	modtime time.Time
	IsDir   bool
}

// Replace any backslashes from windows to forward slashed
func forwardSlashes(target string) string {
	return strings.ReplaceAll(target, fmt.Sprintf("%c", os.PathSeparator), "/")
}

// NewRepo creates the repo of the given kind. The repo is nil without any
// error when kind is "none" or empty, callers must check for it.
func NewRepo(kind string, opts *config.Options) (Repo, error) {
	var (
		repo Repo
		err  error
	)

	switch kind {
	case "s3":
		repo, err = NewS3Repo(opts)
		if err != nil {
			return nil, fmt.Errorf("failed to prepare S3 repo: %w", err)
		}
	case "b2":
		repo, err = NewB2Repo(opts)
		if err != nil {
			return nil, fmt.Errorf("failed to prepare B2 repo: %w", err)
		}
	case "sftp":
		repo, err = NewSFTPRepo(opts)
		if err != nil {
			return nil, fmt.Errorf("failed to prepare sftp repo: %w", err)
		}
	case "gcs":
		repo, err = NewGCSRepo(opts)
		if err != nil {
			return nil, fmt.Errorf("failed to prepare GCS repo: %w", err)
		}
	case "azure":
		repo, err = NewAzRepo(opts)
		if err != nil {
			return nil, fmt.Errorf("failed to prepare Azure repo: %w", err)
		}
	case "none", "":
		return nil, nil
	default:
		return nil, fmt.Errorf("failed to prepare repo, unknown type: %s", kind)
	}

	return repo, nil
}

type b2repo struct {
	appKey                string
	b2Bucket              *b2.Bucket
	b2Client              *b2.Client
	bucket                string
	concurrentConnections int
	ctx                   context.Context
	forcePath             bool
	keyID                 string
}

type s3repo struct {
	region     string
	bucket     string
	profile    string
	keyID      string
	secret     string
	endPoint   string
	forcePath  bool
	disableSSL bool
	ctx        context.Context
	client     *s3.Client
	transfer   *transfermanager.Client
}

func NewB2Repo(opts *config.Options) (*b2repo, error) {
	r := &b2repo{
		appKey:                opts.B2AppKey,
		bucket:                opts.B2Bucket,
		concurrentConnections: opts.B2ConcurrentConnections,
		ctx:                   context.Background(),
		forcePath:             opts.B2ForcePath,
		keyID:                 opts.B2KeyID,
	}

	// logger.Verbosef(
	// 	"starting b2 client with %d connections to endpoint to bucket %s \n",
	// 	r.concurrentConnections,
	// 	r.bucket,
	// )
	client, err := b2.NewClient(r.ctx, r.keyID, r.appKey)

	if err != nil {
		return nil, fmt.Errorf("could not create B2 session: %w", err)
	}

	r.b2Client = client

	bucket, err := r.b2Client.Bucket(r.ctx, r.bucket)

	if err != nil {
		return nil, fmt.Errorf("could not connect to B2 bucket: %w", err)
	}

	r.b2Bucket = bucket

	return r, nil
}

func (r *b2repo) Upload(logger *logger.LevelLog, path string, target string) (err error) {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer helpers.WrappedClose(f, &err)

	w := r.b2Bucket.Object(target).NewWriter(r.ctx)
	defer helpers.WrappedClose(w, &err)

	w.ConcurrentUploads = r.concurrentConnections

	logger.Infof("uploading %s to B2 bucket %s\n", path, r.bucket)
	if _, err := io.Copy(w, f); err != nil {
		return err
	}

	return nil
}

func (r *b2repo) Download(logger *logger.LevelLog, target string, path string) (err error) {
	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("download error: %w", err)
	}
	defer helpers.WrappedClose(f, &err)

	bucket := r.b2Bucket

	logger.Infof("downloading %s from B2 bucket %s to %s\n", target, r.bucket, path)

	rf := bucket.Object(target).NewReader(r.ctx)
	rf.ConcurrentDownloads = r.concurrentConnections
	defer helpers.WrappedClose(rf, &err)

	if err != nil {
		return err
	}

	if _, err := io.Copy(f, rf); err != nil {
		return err
	}

	return nil
}

func (r *b2repo) Close() error {
	return nil
}

func (r *b2repo) List(_ *logger.LevelLog, prefix string) ([]Item, error) {

	files := make([]Item, 0)

	i := r.b2Bucket.List(r.ctx, b2.ListPrefix(prefix))
	for i.Next() {
		obj := i.Object()

		attributes, err := obj.Attrs(r.ctx)

		if err != nil {
			return nil, err
		}

		files = append(files, Item{
			Key:     obj.Name(),
			modtime: attributes.LastModified,
		},
		)
	}

	return files, i.Err()
}

func (r *b2repo) Remove(path string) error {
	ctx, cancel := context.WithCancel(r.ctx)

	defer cancel()

	return r.b2Bucket.Object(path).Delete(ctx)
}

func NewS3Repo(opts *config.Options) (*s3repo, error) {
	r := &s3repo{
		region:     opts.S3Region,
		bucket:     opts.S3Bucket,
		profile:    opts.S3Profile,
		keyID:      opts.S3KeyID,
		secret:     opts.S3Secret,
		endPoint:   opts.S3EndPoint,
		forcePath:  opts.S3ForcePath,
		disableSSL: opts.S3DisableTLS,
		ctx:        context.Background(),
	}

	// Only compute checksums of requests and validate the ones of responses
	// when the API requires it, like the version 1 of the SDK did: many S3
	// compatible services do not support the checksums the version 2 sends
	// by default.
	loadOpts := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithRequestChecksumCalculation(aws.RequestChecksumCalculationWhenRequired),
		awsconfig.WithResponseChecksumValidation(aws.ResponseChecksumValidationWhenRequired),
	}

	if r.region != "" {
		loadOpts = append(loadOpts, awsconfig.WithRegion(r.region))
	}

	if r.profile != "" {
		loadOpts = append(loadOpts, awsconfig.WithSharedConfigProfile(r.profile))
	}

	if r.keyID != "" {
		loadOpts = append(loadOpts, awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(r.keyID, r.secret, ""),
		))
	}

	cfg, err := awsconfig.LoadDefaultConfig(r.ctx, loadOpts...)
	if err != nil {
		return nil, fmt.Errorf("could not load AWS configuration: %w", err)
	}

	r.client = s3.NewFromConfig(cfg, func(o *s3.Options) {
		if r.endPoint != "" {
			o.BaseEndpoint = aws.String(s3EndpointURL(r.endPoint, r.disableSSL))
		}
		o.UsePathStyle = r.forcePath
		o.EndpointOptions.DisableHTTPS = r.disableSSL
	})

	r.transfer = transfermanager.New(r.client, func(o *transfermanager.Options) {
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.DisableChecksumValidation = true
	})

	return r, nil
}

// s3EndpointURL returns the endpoint as an URL, the version 2 of the SDK
// requires a scheme in the endpoint. When the endpoint has no scheme, use
// http when TLS is disabled, https otherwise, like the version 1 did.
func s3EndpointURL(endpoint string, disableTLS bool) string {
	if strings.Contains(endpoint, "://") {
		return endpoint
	}

	if disableTLS {
		return "http://" + endpoint
	}

	return "https://" + endpoint
}

func (r *s3repo) Close() error {
	return nil
}

func (r *s3repo) Upload(logger *logger.LevelLog, path string, target string) (err error) {
	file, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("upload error: %w", err)
	}
	defer helpers.WrappedClose(file, &err)

	logger.Infof("uploading %s to S3 bucket %s\n", path, r.bucket)
	_, err = r.transfer.UploadObject(r.ctx, &transfermanager.UploadObjectInput{
		Bucket: aws.String(r.bucket),
		Key:    aws.String(forwardSlashes(target)),
		Body:   file,
	})

	if err != nil {
		return fmt.Errorf("unable to upload %q to %q: %w", path, r.bucket, err)
	}

	return nil
}

func (r *s3repo) Download(logger *logger.LevelLog, target string, path string) (err error) {
	file, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("download error: %w", err)
	}
	defer helpers.WrappedClose(file, &err)

	logger.Infof("downloading %s from S3 bucket %s to %s\n", target, r.bucket, path)
	_, err = r.transfer.DownloadObject(r.ctx, &transfermanager.DownloadObjectInput{
		Bucket:   aws.String(r.bucket),
		Key:      aws.String(forwardSlashes(target)),
		WriterAt: file,
	})

	if err != nil {
		return fmt.Errorf("unable to download %q from %q: %w", target, r.bucket, err)
	}

	return nil
}

func (r *s3repo) List(_ *logger.LevelLog, prefix string) ([]Item, error) {
	files := make([]Item, 0)

	paginator := s3.NewListObjectsV2Paginator(r.client, &s3.ListObjectsV2Input{
		Bucket: aws.String(r.bucket),
		Prefix: aws.String(forwardSlashes(prefix)),
	})

	for paginator.HasMorePages() {
		page, err := paginator.NextPage(r.ctx)
		if err != nil {
			return files, fmt.Errorf("could not list items in S3 bucket %s: %w", r.bucket, err)
		}

		for _, item := range page.Contents {
			files = append(files, Item{
				Key:     aws.ToString(item.Key),
				modtime: aws.ToTime(item.LastModified),
			})
		}
	}

	return files, nil
}

func (r *s3repo) Remove(path string) error {
	_, err := r.client.DeleteObject(r.ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(r.bucket),
		Key:    aws.String(forwardSlashes(path)),
	})

	if err != nil {
		return fmt.Errorf("could not remove %s from S3 bucket %s: %w", path, r.bucket, err)
	}

	return nil
}

type sftpRepo struct {
	host             string
	port             string
	user             string
	password         string
	identityFile     string
	baseDir          string
	disableHostCheck bool
	conn             *ssh.Client
	client           *sftp.Client
}

func expandHomeDir(path string) (string, error) {
	expanded := filepath.Clean(path)

	if strings.HasPrefix(path, "~") {
		var (
			homeDir string
			err     error
		)

		parts := strings.SplitN(path, "/", 2)
		username := parts[0][1:]

		if username == "" {
			homeDir, err = os.UserHomeDir()
			if err != nil || homeDir == "" {
				u, err := user.Current()
				if err != nil {
					return expanded, fmt.Errorf("could not expand ~: %w", err)
				}

				homeDir = u.HomeDir
				if homeDir == "" {
					return expanded, fmt.Errorf("could not expand ~: empty home directory")
				}
			}

		} else {
			u, err := user.Lookup(username)
			if err != nil {
				return expanded, fmt.Errorf("could not expand ~%s: %w", username, err)
			}

			homeDir = u.HomeDir
			if homeDir == "" {
				return expanded, fmt.Errorf("could not expand ~%s: empty home directory", username)
			}
		}

		expanded = filepath.Clean(filepath.Join(homeDir, parts[1]))
	}

	return expanded, nil
}

func hostKeyCheck(ignore bool) ssh.HostKeyCallback {
	if ignore {
		return ssh.InsecureIgnoreHostKey()
	}

	knownHostsFiles := make([]string, 0)
	for _, p := range []string{"/etc/ssh/ssh_known_hosts", "~/.ssh/known_hosts"} {
		path, err := expandHomeDir(p)
		if err != nil {
			continue
		}

		// Check if the file is there to mitigate a complete failure
		// when loading all files in knownhosts.New()
		_, err = os.Stat(path)
		if err != nil {
			continue
		}

		knownHostsFiles = append(knownHostsFiles, path)
	}

	if len(knownHostsFiles) == 0 {
		// No host keys can be loaded for checking, return a callback
		// that fails all the time
		return func(hostname string, remote net.Addr, key ssh.PublicKey) error {
			return fmt.Errorf("ssh: no local keys to check host key")
		}
	}

	knownHostsKeyCb, err := knownhosts.New(knownHostsFiles...)
	if err != nil {
		return func(hostname string, remote net.Addr, key ssh.PublicKey) error {
			return fmt.Errorf("ssh: unable to load local keys to check host key")
		}
	}

	return knownHostsKeyCb
}

func pubKeyAuth(identity string, passphrase string) ([]ssh.Signer, error) {
	signers := make([]ssh.Signer, 0)

	if identity != "" {
		path, err := expandHomeDir(identity)
		if err != nil {
			return nil, fmt.Errorf("ssh: unable to load private key: %w", err)
		}

		key, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("ssh: could not read %s: %w", path, err)
		}

		signer, err := ssh.ParsePrivateKey(key)
		if err != nil {
			var passError *ssh.PassphraseMissingError
			if errors.As(err, &passError) {
				signer, err = ssh.ParsePrivateKeyWithPassphrase(key, []byte(passphrase))
				if err != nil {
					return nil, fmt.Errorf("ssh: could not decrypt %s: %w", path, err)
				}
			} else {
				return nil, fmt.Errorf("ssh: could not parse %s: %w", path, err)
			}
		}

		signers = append(signers, signer)
	}

	// ssh-agent(1) provides a UNIX socket at $SSH_AUTH_SOCK. We try to get
	// its keys but do not fail if it is not available
	socket := os.Getenv("SSH_AUTH_SOCK")
	conn, err := net.Dial("unix", socket)
	if err != nil {
		return signers, nil
	}

	agentClient := agent.NewClient(conn)
	agentSigners, err := agentClient.Signers()
	if err != nil {
		return signers, nil
	}

	signers = append(signers, agentSigners...)

	return signers, nil
}

func NewSFTPRepo(opts *config.Options) (*sftpRepo, error) {
	r := &sftpRepo{
		host:             opts.SFTPHost,
		port:             opts.SFTPPort,
		user:             opts.SFTPUsername,
		password:         opts.SFTPPassword,
		baseDir:          opts.SFTPDirectory,
		identityFile:     opts.SFTPIdentityFile,
		disableHostCheck: opts.SFTPIgnoreKnownHosts,
	}

	if r.port == "" {
		r.port = "22"
	}

	if r.user == "" {
		u, err := user.Current()
		if err != nil {
			return nil, fmt.Errorf("could not retrieve current username: %w", err)
		}

		r.user = u.Username
	}

	if r.password == "" {
		r.password = os.Getenv("PGBK_SSH_PASS")
	}

	// Prepare authentication methods for SSH. The password is used for
	// regular password authentication when a private key is not explicitly
	// provided. Otherwise use the password as a passphrase to decrypt the
	// private key. In all cases, we try to get private keys from a running
	// ssh agent
	methods := make([]ssh.AuthMethod, 0)
	if r.identityFile == "" && r.password != "" {
		methods = append(methods, ssh.Password(r.password))
	}

	signers, err := pubKeyAuth(r.identityFile, r.password)
	if err != nil {
		return nil, err
	}

	methods = append(methods, ssh.PublicKeys(signers...))

	config := &ssh.ClientConfig{
		User:            r.user,
		Auth:            methods,
		HostKeyCallback: hostKeyCheck(r.disableHostCheck),
	}

	// Connect to the remote server and perform the SSH handshake.
	hostport := fmt.Sprintf("%s:%s", r.host, r.port)
	conn, err := ssh.Dial("tcp", hostport, config)
	if err != nil {
		return nil, fmt.Errorf("unable to connect to %s: %w", hostport, err)
	}

	r.conn = conn

	// Open a sftp client over the SSH connection, it is safe to use it
	// concurrently, so we keep it in the repo struct
	client, err := sftp.NewClient(r.conn)
	if err != nil {
		return nil, fmt.Errorf("could not open sftp session: %w", err)
	}

	r.client = client

	return r, nil
}

func (r *sftpRepo) Close() error {
	return errors.Join(r.client.Close(), r.conn.Close())
}

func (r *sftpRepo) Upload(logger *logger.LevelLog, path string, target string) (err error) {
	logger.Infof("uploading %s to %s:%s using sftp\n", path, r.host, r.baseDir)

	src, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("sftp: could not open source %s: %w", path, err)
	}
	defer helpers.WrappedClose(src, &err)

	rpath := filepath.Join(r.baseDir, target)
	targetDir := filepath.Dir(rpath)

	// sftp requires slash as path separator
	if os.PathSeparator != '/' {
		rpath = strings.ReplaceAll(rpath, string(os.PathSeparator), "/")
		targetDir = strings.ReplaceAll(targetDir, string(os.PathSeparator), "/")
	}
	logger.Verboseln("sftp remote path is:", rpath)

	// Target directory must be created first
	if targetDir != "." && targetDir != "/" {
		if err := r.client.MkdirAll(targetDir); err != nil {
			return fmt.Errorf("sftp: could not create parent directory of %s: %w", rpath, err)
		}
	}

	dst, err := r.client.Create(rpath)
	if err != nil {
		return fmt.Errorf("sftp: could not open destination %s: %w", rpath, err)
	}
	defer helpers.WrappedClose(dst, &err)

	if _, err := io.Copy(dst, src); err != nil {
		return fmt.Errorf("sftp: could not send data with sftp: %s", err)
	}

	return err
}

func (r *sftpRepo) Download(logger *logger.LevelLog, target string, path string) (err error) {
	logger.Infof("downloading %s from %s:%s using sftp\n", target, r.host, r.baseDir)

	dst, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("sftp: could not open or create %s: %w", path, err)
	}
	defer helpers.WrappedClose(dst, &err)

	rpath := filepath.Join(r.baseDir, target)

	// sftp requires slash as path separator
	if os.PathSeparator != '/' {
		rpath = strings.ReplaceAll(rpath, string(os.PathSeparator), "/")
	}
	logger.Verboseln("sftp remote path is:", rpath)

	src, err := r.client.Open(rpath)
	if err != nil {
		return fmt.Errorf("sftp: could not open %s on %s: %w", rpath, r.host, err)
	}
	defer helpers.WrappedClose(src, &err)

	if _, err := io.Copy(dst, src); err != nil {
		return fmt.Errorf("sftp: could not receive data with sftp: %s", err)
	}

	return err
}

func (r *sftpRepo) List(logger *logger.LevelLog, prefix string) (items []Item, rerr error) {
	items = make([]Item, 0)

	// sftp requires slash as path separator
	baseDir := r.baseDir
	if os.PathSeparator != '/' {
		baseDir = strings.ReplaceAll(baseDir, string(os.PathSeparator), "/")
	}

	w := r.client.Walk(baseDir)
	for w.Step() {
		if err := w.Err(); err != nil {
			rerr = err
			continue
		}

		// RelPath() makes use of functions of the filepath std module
		// that take care of putting back the proper os.PathSeparator
		// if it find some slashes, so we can compare paths without
		// worrying about path separators
		path := helpers.RelPath(logger, baseDir, w.Path())

		if !strings.HasPrefix(path, prefix) {
			continue
		}

		finfo := w.Stat()
		items = append(items, Item{
			Key:     path,
			modtime: finfo.ModTime(),
			IsDir:   finfo.IsDir(),
		})
	}

	return
}

func (r *sftpRepo) Remove(path string) error {
	rpath := filepath.Join(r.baseDir, path)

	// sftp requires slash as path separator
	if os.PathSeparator != '/' {
		rpath = strings.ReplaceAll(rpath, string(os.PathSeparator), "/")
	}

	if err := r.client.Remove(rpath); err != nil {
		return err
	}

	return nil
}

type gcsRepo struct {
	bucket  string
	url     string // Endpoint URL
	keyFile string
	client  *storage.Client
}

func NewGCSRepo(opts *config.Options) (*gcsRepo, error) {
	r := &gcsRepo{
		bucket:  opts.GCSBucket,
		url:     opts.GCSEndPoint,
		keyFile: opts.GCSCredentialsFile,
	}

	options := make([]option.ClientOption, 0)
	if r.url != "" {
		options = append(options, option.WithEndpoint(r.url))
	}

	if r.keyFile != "" {
		options = append(options, option.WithAuthCredentialsFile(option.ServiceAccount, r.keyFile))
	}

	client, err := storage.NewClient(context.Background(), options...)
	if err != nil {
		return nil, fmt.Errorf("could not create GCS client: %w", err)
	}

	r.client = client

	return r, nil
}

func (r *gcsRepo) Close() error {
	return r.client.Close()
}

func (r *gcsRepo) Upload(logger *logger.LevelLog, path string, target string) (err error) {
	file, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("upload error: %w", err)
	}
	defer helpers.WrappedClose(file, &err)

	obj := r.client.Bucket(r.bucket).Object(forwardSlashes(target)).NewWriter(context.Background())
	// The upload is done asynchronously, the error returned by Close()
	// says if it was successful
	defer helpers.WrappedClose(obj, &err)

	logger.Infof("uploading %s to GCS bucket %s\n", path, r.bucket)
	if _, err := io.Copy(obj, file); err != nil {
		return fmt.Errorf("could not write data to GCS object: %w", err)
	}

	return err
}

func (r *gcsRepo) Download(logger *logger.LevelLog, target string, path string) (err error) {
	file, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("download error: %w", err)
	}
	defer helpers.WrappedClose(file, &err)

	obj, err := r.client.Bucket(r.bucket).
		Object(forwardSlashes(target)).
		NewReader(context.Background())
	if err != nil {
		return fmt.Errorf("download error: %w", err)
	}
	defer helpers.WrappedClose(obj, &err)

	logger.Infof("downloading %s from GCS bucket %s to %s\n", target, r.bucket, path)
	if _, err := io.Copy(file, obj); err != nil {
		return fmt.Errorf("could not read data from GCS object: %w", err)
	}

	return err
}

func (r *gcsRepo) List(logger *logger.LevelLog, prefix string) (items []Item, rerr error) {
	items = make([]Item, 0)

	it := r.client.Bucket(r.bucket).
		Objects(context.Background(), &storage.Query{Prefix: forwardSlashes(prefix)})
	for {
		attrs, err := it.Next()
		if err == iterator.Done {
			break
		}

		if err != nil {
			logger.Warnln("could not list remote file:", err)
			rerr = err
			break
		}

		items = append(items, Item{
			Key:     attrs.Name,
			modtime: attrs.Updated,
		})
	}

	return
}

func (r *gcsRepo) Remove(path string) error {
	if err := r.client.Bucket(r.bucket).Object(forwardSlashes(path)).Delete(context.Background()); err != nil {
		return fmt.Errorf("could not remove %s from GCS bucket %s: %w", path, r.bucket, err)
	}

	return nil
}

type azRepo struct {
	container string
	account   string
	key       string
	endpoint  string
	client    *azblob.Client
}

func NewAzRepo(opts *config.Options) (*azRepo, error) {
	r := &azRepo{
		container: opts.AzureContainer,
		account:   opts.AzureAccount,
		key:       opts.AzureKey,
		endpoint:  opts.AzureEndpoint,
	}

	var (
		client *azblob.Client
		err    error
	)

	if r.account == "" {
		r.account = os.Getenv("AZURE_STORAGE_ACCOUNT")
	}

	if r.key == "" {
		r.key = os.Getenv("AZURE_STORAGE_KEY")
	}

	if r.account == "" {
		client, err = azblob.NewClientWithNoCredential(r.endpoint, nil)
		if err != nil {
			return nil, fmt.Errorf("could not create anonymous Azure client: %w", err)
		}
	} else {
		credential, err := azblob.NewSharedKeyCredential(r.account, r.key)
		if err != nil {
			return nil, fmt.Errorf("could not setup Azure credentials: %w", err)
		}

		url := fmt.Sprintf("https://%s.%s", r.account, r.endpoint)

		client, err = azblob.NewClientWithSharedKeyCredential(url, credential, nil)
		if err != nil {
			return nil, fmt.Errorf("could not create Azure client: %w", err)
		}
	}

	r.client = client

	return r, nil
}

func (r *azRepo) Upload(logger *logger.LevelLog, path string, target string) (err error) {
	file, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("upload error: %w", err)
	}
	defer helpers.WrappedClose(file, &err)

	logger.Infof("uploading %s to Azure container %s\n", path, r.container)
	_, err = r.client.UploadFile(context.Background(), r.container, path, file, nil)
	if err != nil {
		return fmt.Errorf("could not upload %s to Azure: %w", path, err)
	}

	return err
}

func (r *azRepo) Download(logger *logger.LevelLog, target string, path string) (err error) {
	file, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("download error: %w", err)
	}
	defer helpers.WrappedClose(file, &err)

	logger.Infof("downloading %s from Azure container %s\n", target, r.container)
	_, err = r.client.DownloadFile(context.Background(), r.container, target, file, nil)
	if err != nil {
		return fmt.Errorf("could not download %s from Azure: %w", target, err)
	}

	return err
}

func (r *azRepo) List(_ *logger.LevelLog, prefix string) ([]Item, error) {
	p := forwardSlashes(prefix)
	pager := r.client.NewListBlobsFlatPager(r.container, &azblob.ListBlobsFlatOptions{
		Prefix: &p,
	})

	files := make([]Item, 0)
	for pager.More() {
		resp, err := pager.NextPage(context.Background())
		if err != nil {
			return nil, fmt.Errorf("could not fully list Azure container %s: %w", r.container, err)
		}

		for _, v := range resp.Segment.BlobItems {
			file := Item{
				Key:     *v.Name,
				modtime: *v.Properties.LastModified,
			}

			files = append(files, file)
		}
	}

	return files, nil
}

func (r *azRepo) Remove(path string) error {

	if _, err := r.client.DeleteBlob(context.Background(), r.container, forwardSlashes(path), nil); err != nil {
		return fmt.Errorf("could not remove blob from Azure container %s: %w", r.container, err)
	}

	return nil
}

func (r *azRepo) Close() error {
	return nil
}

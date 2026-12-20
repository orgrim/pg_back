Upload, list, download and purge dumps on an S3 compatible object store,
using a single Garage node.

Fail when garage cannot be found, either from the GARAGE environment
variable or in PATH:

  $ GARAGE=${GARAGE:-$(command -v garage)}
  $ test -x "$GARAGE" || exit 80

Find the PostgreSQL binaries:

  $ PGBIN=${PGBIN:-$(ls -d /usr/lib/postgresql/*/bin 2>/dev/null | sort -V | tail -n 1)}
  $ PGBIN=${PGBIN:-$(pg_config --bindir)}
  $ export PATH="$PGBIN:$PATH"

Work in a dedicated directory: $TMPDIR is shared by all the tests of a run.
Initialize and start a PostgreSQL instance, only listening on a socket in
that directory, and load the test data:

  $ W=$TMPDIR/s3-garage
  $ mkdir -p $W/logs
  $ initdb $W/pg > $W/logs/initdb.log 2>&1
  $ pg_ctl -D $W/pg -l $W/logs/pg.log start \
  >   -o "-c listen_addresses='' -c unix_socket_directories='$W'" > /dev/null 2>&1
  $ psql -X -q -h $W postgres -f $TESTDIR/testdata/fixture.sql > /dev/null

Start a Garage server, listening on 127.0.0.1:

  $ mkdir $W/garage
  $ cat > $W/garage/garage.toml <<EOF
  > metadata_dir = "$W/garage/meta"
  > data_dir = "$W/garage/data"
  > db_engine = "sqlite"
  > replication_factor = 1
  > rpc_bind_addr = "127.0.0.1:3901"
  > rpc_public_addr = "127.0.0.1:3901"
  > rpc_secret = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
  > [s3_api]
  > s3_region = "garage"
  > api_bind_addr = "127.0.0.1:3900"
  > root_domain = ".s3.garage.localhost"
  > EOF

  $ "$GARAGE" -c $W/garage/garage.toml server > $W/logs/garage.log 2>&1 &
  $ GARAGE_PID=$!
  $ garage() { "$GARAGE" -c $W/garage/garage.toml "$@"; }

Stop PostgreSQL and Garage at teardown:

  $ trap "pg_ctl -D $W/pg stop > /dev/null 2>&1; kill $GARAGE_PID" EXIT

Wait for Garage to answer, then create the layout of the cluster, a bucket
and a key allowed to use it:

  $ for i in $(seq 50); do garage status > /dev/null 2>&1 && break; sleep 0.2; done
  $ garage layout assign -z dc1 -c 1G "$(garage node id -q 2>/dev/null | cut -d@ -f1)" > /dev/null 2>&1
  $ garage layout apply --version 1 > /dev/null 2>&1
  $ garage bucket create pgback > /dev/null 2>&1
  $ garage key import --yes -n pgback GK0123456789abcdef01234567 \
  >   0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef > /dev/null 2>&1
  $ garage bucket allow --read --write --owner pgback --key pgback > /dev/null 2>&1

Options to use the bucket with pg_back. Garage needs path style requests and
the endpoint has no TLS:

  $ S3_OPTS="--s3-endpoint 127.0.0.1:3900 --s3-tls no --s3-force-path yes
  >   --s3-region garage --s3-bucket pgback
  >   --s3-key-id GK0123456789abcdef01234567
  >   --s3-secret 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

Take a backup and upload it under the e2e prefix. The quiet mode hides the
messages of the dump and upload workers, which are not output in a stable
order:

  $ pg_back -q --host $W --dbname postgres \
  >   --backup-directory $W/backups --upload s3 --upload-prefix e2e $S3_OPTS

List the remote files:

  $ pg_back --list-remote s3 $S3_OPTS | LC_ALL=C sort
  e2e/b1_*.dump (glob)
  e2e/b2_*.dump (glob)
  e2e/hba_file_*.out (glob)
  e2e/ident_file_*.out (glob)
  e2e/pg_globals_*.sql (glob)
  e2e/pg_settings_*.out (glob)
  e2e/postgres_*.dump (glob)

Download them in another directory, they must be identical to the local
files:

  $ pg_back -q --download s3 --backup-directory $W/downloads $S3_OPTS 'e2e/*'
  $ diff -r $W/backups $W/downloads/e2e && echo "downloaded files are identical"
  downloaded files are identical

Take another backup one second later, purging the local and remote files older
than this backup: only the files of the new backup must remain, both locally
and remotely:

  $ sleep 1
  $ pg_back -q --host $W --dbname postgres \
  >   --backup-directory $W/backups --upload s3 --upload-prefix e2e $S3_OPTS \
  >   --purge-remote yes --purge-older-than 0 --purge-min-keep 0

  $ ls $W/backups | wc -l
  7
  $ pg_back --list-remote s3 $S3_OPTS | sed 's|^e2e/||' | LC_ALL=C sort > $W/remote.txt
  $ ls $W/backups | LC_ALL=C sort | diff - $W/remote.txt && echo "remote files match local files"
  remote files match local files

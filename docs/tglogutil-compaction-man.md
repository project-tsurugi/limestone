# `tglogutil-compaction` - reorganize a Tsurugi transaction log directory

`tglogutil compaction` command reorganizes a Tsurugi transaction log directory that contains redundant data to reduce disk space usage.

## SYNOPSIS

```
$ tglogutil compaction [options] <dblogdir>
```

## DESCRIPTION

Reorganize the transaction log data specified by `<dblogdir>`.
Specify the location set in the `log_location` parameter in the `[datastore]` section of the configuration file of Tsurugi server (`tsurugi.ini`).

The compacted data is assembled in a temporary working directory that the command creates next to `dblogdir`, on the same filesystem, and finally renames onto `dblogdir`. The location of this working directory cannot be changed, so the free space required for compaction must be available on the filesystem that holds `dblogdir`.

The sort in the compaction also writes intermediate files, under `dblogdir` by default; see `--sort-work-dir`.

Options that are valid only for other subcommands are ignored if specified.

Options:
* `--force=<bool>`
    * If `true`, do not prompt before processing (default `false`)
* `--dry-run=<bool>`
    * If `true`, run in dry-run mode: perform the compaction against a temporary directory to verify that it would succeed, but leave `dblogdir` unchanged (default `false`)
    * Even in dry-run mode the temporary directory (created next to `dblogdir`, on the same filesystem) is populated with the compacted pwal, so it requires free space comparable to a real run on the `dblogdir` filesystem, except for blob data, which is not copied in dry-run mode; the temporary directory is removed on completion.
    * Exception: the startup preparation that `tglogutil` performs is applied even in dry-run mode. Specifically, if `dblogdir` uses an older supported format its manifest file is migrated to the current format, and if the compaction catalog file is missing it is created (this can happen even for a current-format `dblogdir`). Everything else in `dblogdir` is left unchanged.
* `--thread-num=<number>`
    * Number of threads of the sort (default `8`)
    * Each thread uses a buffer of the size given by `--sort-arena-size-mb`, so the sort uses about `thread-num` × `sort-arena-size-mb` MiB of memory (about 2 GiB with the defaults)
* `--sort-arena-size-mb=<number>`
    * Size in MiB of the buffer of each thread of the sort, from 1 to 4096 (default `256`)
* `--sort-work-dir=<path>`
    * Existing directory under which the sort creates its working directory `sorting-XXXXXX` (default: `dblogdir`)
    * The sort writes its intermediate sorted files there. They require free space comparable to the size of the log data, and up to about twice that when the number of sorted files exceeds `--sort-merge-fanin` and they are merged in several passes.
    * The working directory is removed when the sort ends, but may be left behind if the command crashes; remove it manually in that case.
* `--sort-merge-fanin=<number>`
    * Number of sorted files that the sort merges at once, at least 2 (default `128`)
* `--verbose=<bool>`
    * Verbose mode (default `false`)
* `--make-backup=<bool>`
    * If `true`, the original contents of `dblogdir` are not removed but kept by renaming them to another directory on the same filesystem next to `dblogdir` (default `false`). This is not an independent backup: it resides on the same filesystem and is not a copy made elsewhere.
    * When `true`, blob data is copied (not moved) so that both the compacted directory and the renamed directory retain it. This requires additional free space roughly equal to the size of the blob data. If the filesystem does not have enough free space, the command may fail. In that case, back up the directory manually to another location and restore it as needed instead of using this option.
* `-h`, `--help`
    * Display usage information and exit

## EXIT STATUS

* 0: No errors
    * Compaction process completed successfully
* 16: Error
    * Failed to remove temporary directory
* 64 or more: Unable to handle
    * `dblogdir` does not exist
    * `dblogdir` is inaccessible
    * `dblogdir` has file format error
        * Specified a directory that is not the transaction log directory
        * Specified a transaction log directory of unsupported format version
        * `epoch` file does not exist
    * files in `dblogdir` are damaged

## PRECAUTIONS FOR USE

The compaction process involves rewriting data, so it is recommended to back up the entire directory before using this tool.

# build-disk

Keeps cargo build output from filling a disk. It looks for `target/debug`,
`target/release` and the like in the folders you name, shows which are over the
limits, asks, and removes them. It also puts two debug-info settings in your
cargo configuration, which make every build smaller, also in repositories and old
branches that do not have them.

## Install

The same on Windows (PowerShell) and in WSL; do both, they have separate disks.
From the root of this repository:

```sh
cargo install --locked --path tools/build-disk
build-disk install --dry-run    # shows every change, makes none
build-disk install              # shows the same, asks, then does it
```

It looks in your home folder and, on Windows, on every other fixed drive. Name
folders yourself with `--root D:\projects --root C:\Users\me`, once for each.

Every 3 hours it then checks the limits. On Windows a window lists what it would
remove and asks; after a "no" it waits a day. WSL has no window to ask in, so
there it only writes `clean.log`, and `build-disk clean` shows the list and asks.
`build-disk install --unattended` agrees in advance, on either system.

| Limit | Default |
| --- | --- |
| Unused for | 14 days |
| One `target/debug`, `target/release`, ... | 15 GB |
| All of them together, least recently used first | 40 GB |
| Free on the disk | 20 GB |

Change them with the options in `build-disk --help`, or in `settings.toml` in
`.cargo/build-disk` in your home folder. `build-disk uninstall` undoes the
installation.

## What it never removes

- Anything outside a folder with cargo's `CACHEDIR.TAG`, or beside the profile
  folders in it. It does not follow links out of the folders you named.
- A folder a cargo build has locked, a program runs from or has open, or that was
  written to in the last hour.
- Anything that was not in the list you agreed to, or was written to since.

What it does remove, cargo builds again the next time it is needed.

## Give the space in WSL back to Windows

A WSL disk image grows but does not shrink when files are deleted. After a large
clean-up, once, with your distribution's name from `wsl -l -v`:

```powershell
wsl -d Ubuntu -u root fstrim -av
wsl --shutdown
wsl --manage Ubuntu --compact
```

`--compact` needs WSL 2.9.8 or newer (`wsl --version`, `wsl --update`). Older
versions need `diskpart` in an administrator prompt, after `wsl --shutdown`:

```text
select vdisk file="C:\full\path\to\ext4.vhdx"
attach vdisk readonly
compact vdisk
detach vdisk
```

`--shutdown` stops everything running in WSL, Docker Desktop included. WSL can
also shrink the image by itself (`wsl --manage Ubuntu --set-sparse true`), but
still calls that experimental.

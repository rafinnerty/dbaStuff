# SqlThinClone

Writable copies of a SQL Server database in seconds, each taking a few megabytes instead of a full copy of the data.

Ten developers who each need their own copy of a 500 GB database normally need 5 TB of disk and hours of restores. With thin clones they share one read-only 500 GB image, and each clone stores only the pages it changes.

> **Status: v0.1, proof of concept.** The logic that needs no SQL Server or Windows disks is covered by self-tests (52 passing). The disk and attach steps have passed a full run in a Windows lab (SQL Server 2025 on Windows Server 2022) with AdventureWorks and a 50 GB StackOverflow database; see [Lab results](#lab-results). Not affiliated with Redgate; SQL Clone is their product, and this is a from-scratch build of the same core technique.

## How it works

```text
            full backup
                 │  RESTORE (once)
                 ▼
   ┌────────────────────────────┐
   │ images\AW.vhdx (read-only) │   full copy of the database files
   └────────────────────────────┘
        ▲            ▲            ▲      parent
        │            │            │
 clones\dev_alice  clones\dev_bob  clones\test_ci     differencing VHDX: only changed pages
        │            │            │
   mounted to a folder, then CREATE DATABASE ... FOR ATTACH
```

1. **Image.** A VHDX virtual disk is created, formatted, and the backup is restored into it. An optional script runs against the restored database (for example to mask personal data). The database is detached, the disk dismounted, and the file marked read-only.
2. **Clone.** A *differencing* VHDX is created with the image as its parent. Windows reads unchanged blocks from the parent and writes changes to the clone's own file.
3. **Attach.** The SQL Server service account and service SID are granted access to the clone's `.vhdx` file, the disk is mounted to a folder (no drive letter), the same identities are granted access to the database folder, and the database is attached.

   The grant on the `.vhdx` file matters: a disk mounted with `Mount-DiskImage` takes its device permissions from the file's ACL. Without it, SQL Server fails with operating system error 5 (access denied) even when it has full control of the folder. The lab run found this.
4. **Remove.** The database is detached, the disk dismounted and the clone's file deleted. The image and other clones are untouched.

It uses only what ships with Windows: `diskpart` to create the virtual disks, the Storage cmdlets to mount them, and `System.Data.SqlClient` to talk to SQL Server. No Hyper-V role and no extra PowerShell modules.

## Safe by default

Every command that changes something is a **dry run unless you add `-Execute`**. A dry run prints each step with the exact T-SQL and `diskpart` command it would run.

Other guards:
- An image cannot be deleted while any clone depends on it.
- Only files listed in the catalog, and inside the tool's own `images` or `clones` folders, are ever deleted.
- The image file is marked read-only once built.
- Names are checked (a letter, then letters, digits or underscores), and all T-SQL is quoted and escaped.

## Requirements

- Windows Server 2016 or later, or Windows 10 or later, on the SQL Server host
- Windows PowerShell 5.1 or PowerShell 7, run as Administrator (mounting disks needs it)
- SQL Server 2012 or later on the same machine, and a login with `sysadmin` (restore, attach, detach). The tool reads the service account from `sys.dm_server_services`, so a gMSA or virtual account works without extra setup.
- Free space for the image (the full size of the database's files) plus whatever each clone writes
- Databases with data and log files only (no FILESTREAM or full-text catalogs yet), and images up to 2 TB

## Quick start

```powershell
Import-Module .\thin-clone\SqlThinClone

# 1. Review the plan for building an image. Nothing changes.
New-SqlThinCloneImage -Name AW -SqlInstance . -BackupPath D:\Backups\AdventureWorks2022.bak

# 2. Build it.
New-SqlThinCloneImage -Name AW -SqlInstance . -BackupPath D:\Backups\AdventureWorks2022.bak -Execute

# 3. Two clones, a few seconds each.
New-SqlThinClone -Name dev_alice -ImageName AW -SqlInstance . -Execute
New-SqlThinClone -Name dev_bob   -ImageName AW -SqlInstance . -Execute

# 4. See what exists and how much disk each clone uses.
Get-SqlThinClone | Format-Table Kind, Name, Image, SizeMB, Clones

# 5. Clean up.
Remove-SqlThinClone -Name dev_alice -Execute
Remove-SqlThinClone -Name dev_bob -Execute
Remove-SqlThinCloneImage -Name AW -Execute
```

Everything lives under `C:\SqlThinClone` by default (`-Root` changes it):

```text
C:\SqlThinClone\
  catalog.json          images, clones and which image each clone depends on
  images\AW.vhdx        read-only images
  clones\dev_alice.vhdx differencing disks
  mounts\dev_alice\db\  where each clone's files appear while attached
```

To mask data before anyone sees it, pass a script: `-PostRestoreScript .\mask.sql`. It runs against the restored database before the image is sealed, and `GO` separators are supported.

## Lab test

Run this on a Windows SQL Server VM before trusting the tool with anything real. Use a sample database such as AdventureWorks, never production data.

- [x] Dry run of `New-SqlThinCloneImage`: the plan reads correctly and nothing is created under `C:\SqlThinClone`
- [x] Build the image; record how long the restore takes and the size of `AW.vhdx`
- [x] Record the image's hash: `Get-FileHash C:\SqlThinClone\images\AW.vhdx`
- [x] Create two clones; time each one and record the size of each clone file
- [x] Both clones attached at once, so the disk-signature collision handling works
- [x] Update a table in `dev_alice`; the same rows in `dev_bob` are unchanged
- [x] The image hash is unchanged after writing to the clones
- [x] `Remove-SqlThinCloneImage` refuses while the clones exist
- [x] Remove both clones, then the image; nothing is left mounted (`Get-Disk`) and no folders are left under `mounts`
- [ ] Restart the server with a clone attached, then check the disk remounts. (It won't yet; see "Not yet built" below.)

## Lab results

December 2026, on a VirtualBox VM: SQL Server 2025 CU11 on Windows Server 2022, 10 vCPU and 10 GB RAM, data on a dynamically allocated virtual disk. The engine runs as a gMSA.

| | AdventureWorks2022 | StackOverflow2013 |
|---|---|---|
| Backup | 200 MB | 13.9 GB (compressed, copy-only) |
| Build the image (restore into a new VHDX) | 15 s | 735 s |
| Image file | 420 MB | 51,460 MB |
| Create a clone | 3.1 s and 2.5 s | 10.3 s and 3.6 s |
| Clone file after attach | 36 MB each | 36 MB each |
| Remove a clone | about 4.5 s | 6.6 s and 4.6 s |

Clone time does not grow with the size of the database: a clone is a new differencing disk, a mount and an attach.

A clone of the 50 GB database holds 106.5 million rows, and `DBCC CHECKDB` on it came back clean in 307 s.

Every check in the list above passed for both databases. Both clones of a database were attached at once (Windows gave the second disk a new signature), a table created in one clone did not appear in the other, and the image's hash was the same before and after. Hashing the 51 GB image with `Get-FileHash` took about two hours on this VM, so it is a lab check, not something to run routinely.

## Recovering from a failed run

Commands stop at the first failed step and say which one. The steps before it are not undone automatically. To tidy up by hand:

1. `Get-DiskImage -ImagePath <the .vhdx>`; if it shows `Attached`, run `Dismount-DiskImage -ImagePath <the .vhdx>`.
2. If a database was attached, detach it in SSMS or with `sp_detach_db`.
3. Delete the `.vhdx` file and the empty folder under `mounts`.
4. Run `Get-SqlThinClone`; an entry is only added to the catalog by the last step, so a failed run leaves none.

If the server stops after an image is built (it is in the catalog and its file is read-only), the image is complete and can be used as it is.

## Not yet built

These are what a product such as Redgate SQL Clone adds on top of the core technique:

- **Remount after a reboot.** Mounted disks don't survive a restart. A scheduled task that remounts clones at start-up is the next feature.
- **Images on a file share,** so clones on many servers share one image. VHDX parents work over SMB, but performance and permissions need testing.
- **Built-in data masking** rather than a script you supply.
- **Self-service:** owners, expiry dates, quotas, a web UI or API.
- **TDE-encrypted databases** (certificates must exist on each instance), FILESTREAM and full-text.
- **Linux and containers,** where LVM or ZFS snapshots would replace VHDX.
- **Locking,** so two people running commands at once can't corrupt the catalog.

## Tests

```powershell
pwsh -NoProfile -File .\thin-clone\tests\Invoke-SelfTest.ps1
```

The self-tests need no SQL Server, no Windows and no extra modules. They cover naming and quoting, the file layout taken from `RESTORE FILELISTONLY`, the generated T-SQL and `diskpart` text, the catalog, the delete guards (run against dummy files), and the guarantee that a dry run changes nothing.

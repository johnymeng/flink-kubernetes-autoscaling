# Human TODO: Azure billing and faster disk

For the human operator; this is not an instruction to create Azure resources.

- [ ] Set up and verify Azure cost/billing limits and alerts before trying a
  Premium disk. Azure budgets and alerts may not be hard spending caps.
- [ ] After billing is ready, decide whether to try a separate Premium SSD v2
  data disk on the existing four-vCPU VM. On December 11, a 64 GiB disk was
  estimated at about $0.17/day ($5.14 per 730-hour month), in addition to the
  existing disk and VM. Verify current pricing, subscription support, quota,
  and cleanup before creating one; disks incur charges even when the VM is
  stopped.
- [ ] If trying it, ensure RocksDB, checkpoints, and output actually use the
  intended disk. Compare with the existing storage before deciding whether it
  helps. No disk has been created or changed.

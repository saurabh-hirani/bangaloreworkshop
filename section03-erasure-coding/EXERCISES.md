## Section 03 – Erasure Coding Manual Exercise

Goal: manually inspect the bytes produced by the encoder, delete different shard files, decode them back into a playable video, and prove the recovered file still works.

### Manual Walkthrough

1. **Keep the encoded shards**
   - Open `src/test/java/com/bangaloreworkshop/section2/ErasureEncodeTest.java`.
   - In `testEncodeCreatesShardFiles`, temporarily comment out the call to `deleteDirectory(result.directory());` so the shard files remain on disk.
   - Run only this test:
     ```bash
     ./gradlew :section03-erasure-coding:test --tests com.bangaloreworkshop.section2.ErasureEncodeTest.testEncodeCreatesShardFiles
     ```
   - After the test finishes, inspect the `result.directory()` path (add a temporary `System.out.println` or check via debugger) and copy the entire shard directory somewhere safe.

2. **Simulate failures**
   - Still inside `ErasureEncodeTest`, edit the helper `deleteShardFiles(Result result)` to remove a different combination of shard files (e.g. delete every other shard, only parity shards, etc.). Keep the total deletions ≤ number of parity shards.
   - These deletions mimic losing individual disks.

3. **Decode and keep the recovered video**
   - In `decodeRecoversWhenShardsMissing`, temporarily comment out `Files.deleteIfExists(decodedFile);` so the reconstructed file persists.
   - Run the decode test:
     ```bash
     ./gradlew :section03-erasure-coding:test --tests com.bangaloreworkshop.section2.ErasureEncodeTest.decodeRecoversWhenShardsMissing
     ```
   - Note the printed/inspected `decodedFile` path. Copy that file, rename it with an `.mp4` extension (e.g. `decoded-recovered.mp4`), and try playing it in any video player to confirm integrity.

4. **Experiment**
   - Repeat steps 2–3 while deleting different shards to see which combinations are still recoverable.
   - When finished, revert the temporary comments/prints so the tests clean up after themselves again.

This manual lab reinforces that the erasure-coded shards really do reconstruct the original media even when some shard files are missing.


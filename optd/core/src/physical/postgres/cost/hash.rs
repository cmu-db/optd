use super::{PgPlanningMetadata, upper::aligned};

/// PG19 `ExecChooseHashTableSize` for 64-bit servers. Hash join costs need
/// the virtual bucket count and whether a rescan must rebuild the table.
pub(in crate::physical::postgres) struct HashLayout {
    pub buckets: f64,
    pub batches: f64,
}

impl HashLayout {
    pub(super) fn rescan_policy(&self) -> super::RescanPolicy {
        if self.batches > 1.0 {
            super::RescanPolicy::Restart
        } else {
            super::RescanPolicy::ReuseBuild
        }
    }
}

fn next_power_of_two(n: f64) -> f64 {
    2.0_f64.powf(n.log2().ceil())
}

impl PgPlanningMetadata {
    pub(in crate::physical::postgres) fn hash_group_overflows(
        &self,
        rows: f64,
        width: f64,
    ) -> bool {
        rows * (24.0 + aligned(width)) > self.work_mem_bytes as f64 * self.hash_mem_multiplier
    }

    pub(in crate::physical::postgres) fn hash_layout(
        &self,
        rows: f64,
        width: f64,
        shared_workers: usize,
    ) -> HashLayout {
        let memory = self.work_mem_bytes as f64 * self.hash_mem_multiplier;
        // HashJoinTupleData and the aligned minimal tuple header use 16 bytes each.
        let tuple_size = 32.0 + aligned(width);
        let tuples = rows * tuple_size;
        let bytes_per_mcv = tuple_size + 8.0 * 8.0 + 4.0 + 16.0;
        let budget = memory * (1.0 + shared_workers as f64);
        let skew = ((budget / bytes_per_mcv).floor() * 0.02).floor() * bytes_per_mcv;
        let usable = budget - skew;
        let max_pointers = 2.0_f64.powf((usable / 8.0).log2().floor().min(26.0));
        let buckets = next_power_of_two(rows.max(1024.0).min(max_pointers));
        if tuples + buckets * 8.0 <= usable {
            return HashLayout {
                buckets,
                batches: 1.0,
            };
        }
        // If combined memory cannot avoid batching, size batches per worker.
        if shared_workers > 0 {
            return self.hash_layout(rows, width, 0);
        }
        let mut buckets =
            next_power_of_two((usable / (tuple_size + 8.0)).floor().max(1.0)).min(max_pointers);
        let mut batches =
            next_power_of_two((tuples / (usable - buckets * 8.0)).clamp(2.0, max_pointers));
        // Walk batch counts back down while the saved file buffers pay for
        // doubling the hash table. MaxAllocSize limits the bucket array.
        let mut allowed = memory;
        while batches > 1.0
            && buckets < 67_108_864.0
            && batches >= (allowed / self.block_size_bytes as f64).floor()
        {
            buckets *= 2.0;
            batches /= 2.0;
            allowed *= 2.0;
        }
        HashLayout { buckets, batches }
    }
}

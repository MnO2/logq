//! Auto-vectorizable kernels: column-versus-constant comparisons producing byte masks,
//! dictionary match broadcast, and selected sums and counts. The f64 comparisons use IEEE
//! semantics and are only used when no NaN is involved.

use crate::simd::bitmap::Bitmap;

// --- Integer filter kernels (auto-vectorizable) ---

/// Compare i64 values >= threshold, write 0/1 bytes.
/// LLVM auto-vectorizes into SIMD compare + byte store.
pub fn filter_ge_i64(data: &[i64], threshold: i64, result: &mut [u8]) {
    for i in 0..data.len() {
        result[i] = (data[i] >= threshold) as u8;
    }
}

pub fn filter_eq_i64(data: &[i64], value: i64, result: &mut [u8]) {
    for i in 0..data.len() {
        result[i] = (data[i] == value) as u8;
    }
}

pub fn filter_gt_i64(data: &[i64], threshold: i64, result: &mut [u8]) {
    for i in 0..data.len() {
        result[i] = (data[i] > threshold) as u8;
    }
}

pub fn filter_le_i64(data: &[i64], threshold: i64, result: &mut [u8]) {
    for i in 0..data.len() {
        result[i] = (data[i] <= threshold) as u8;
    }
}

pub fn filter_lt_i64(data: &[i64], threshold: i64, result: &mut [u8]) {
    for i in 0..data.len() {
        result[i] = (data[i] < threshold) as u8;
    }
}

pub fn filter_ne_i64(data: &[i64], value: i64, result: &mut [u8]) {
    for i in 0..data.len() {
        result[i] = (data[i] != value) as u8;
    }
}

// --- Float filter kernels ---

pub fn filter_ge_f64(data: &[f64], threshold: f64, result: &mut [u8]) {
    for i in 0..data.len() {
        result[i] = (data[i] >= threshold) as u8;
    }
}

pub fn filter_eq_f64(data: &[f64], value: f64, result: &mut [u8]) {
    for i in 0..data.len() {
        result[i] = (data[i] == value) as u8;
    }
}

pub fn filter_gt_f64(data: &[f64], threshold: f64, result: &mut [u8]) {
    for i in 0..data.len() {
        result[i] = (data[i] > threshold) as u8;
    }
}

pub fn filter_lt_f64(data: &[f64], threshold: f64, result: &mut [u8]) {
    for i in 0..data.len() {
        result[i] = (data[i] < threshold) as u8;
    }
}

pub fn filter_le_f64(data: &[f64], threshold: f64, result: &mut [u8]) {
    for i in 0..data.len() {
        result[i] = (data[i] <= threshold) as u8;
    }
}

pub fn filter_ne_f64(data: &[f64], value: f64, result: &mut [u8]) {
    for i in 0..data.len() {
        result[i] = (data[i] != value) as u8;
    }
}

// --- Full pipeline: compare → bytes → bitmap ---

pub fn filter_ge_i64_to_bitmap(data: &[i64], threshold: i64) -> Bitmap {
    let mut bytes = vec![0u8; data.len()];
    filter_ge_i64(data, threshold, &mut bytes);
    Bitmap::pack_from_bytes(&bytes)
}

pub fn filter_eq_i64_to_bitmap(data: &[i64], value: i64) -> Bitmap {
    let mut bytes = vec![0u8; data.len()];
    filter_eq_i64(data, value, &mut bytes);
    Bitmap::pack_from_bytes(&bytes)
}

// --- Aggregation kernels ---

/// Sum i64 values where selection bitmap is set into exact i128.
/// Branch-free multiply-accumulate; formally proved overflow-free for up to 2^64 rows
/// (`sumI64Selected_no_overflow` in `lean/Logq/Bitmap.lean`).
pub fn sum_i64_selected(data: &[i64], selection: &Bitmap) -> i128 {
    let mask = selection.unpack_to_bytes(data.len());
    let mut total: i128 = 0;
    for i in 0..data.len() {
        total += (data[i] as i128) * (mask[i] as i128);
    }
    total
}

/// Count active rows in a selection bitmap.
pub fn count_selected(selection: &Bitmap) -> usize {
    selection.count_ones()
}

// --- Dictionary-encoded string kernels ---

/// Broadcast dictionary code matches into a result bitmap.
/// `match_table` has one entry per dictionary code (true if that code matches).
/// For each row, look up its code in the table.
pub fn dict_broadcast(codes: &[u16], match_table: &[u8], result: &mut [u8]) {
    for i in 0..codes.len() {
        result[i] = match_table[codes[i] as usize];
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::simd::bitmap::Bitmap;

    #[test]
    fn test_filter_ge_i64() {
        let data = [1, 5, 10, 3, 7, 2, 8, 15];
        let mut result = vec![0u8; 8];
        filter_ge_i64(&data, 5, &mut result);
        assert_eq!(result, vec![0, 1, 1, 0, 1, 0, 1, 1]);
    }

    #[test]
    fn test_filter_eq_i64() {
        let data = [1, 5, 5, 3, 5];
        let mut result = vec![0u8; 5];
        filter_eq_i64(&data, 5, &mut result);
        assert_eq!(result, vec![0, 1, 1, 0, 1]);
    }

    #[test]
    fn test_filter_ge_f64() {
        let data = [1.0f64, 5.5, 10.0, 3.0];
        let mut result = vec![0u8; 4];
        filter_ge_f64(&data, 5.0, &mut result);
        assert_eq!(result, vec![0, 1, 1, 0]);
    }

    #[test]
    fn test_filter_ge_i64_to_bitmap() {
        let data: Vec<i64> = (0..128).collect();
        let bm = filter_ge_i64_to_bitmap(&data, 64);
        assert_eq!(bm.count_ones(), 64); // values 64..127
        assert!(!bm.is_set(63));
        assert!(bm.is_set(64));
    }

    #[test]
    fn test_filter_ge_i64_1024() {
        let data: Vec<i64> = (0..1024).collect();
        let bm = filter_ge_i64_to_bitmap(&data, 512);
        assert_eq!(bm.count_ones(), 512);
    }

    #[test]
    fn test_sum_i64_selected() {
        let data = [10i64, 20, 30, 40, 50];
        let mut bm = Bitmap::all_unset(5);
        bm.set(0);
        bm.set(2);
        bm.set(4); // select 10, 30, 50
        assert_eq!(sum_i64_selected(&data, &bm), 90);
    }

    #[test]
    fn test_sum_i64_all_large() {
        let data = [i64::MAX, i64::MAX, -i64::MAX];
        let bm = Bitmap::all_set(3);
        assert_eq!(sum_i64_selected(&data, &bm), i64::MAX as i128);
    }

    #[test]
    fn test_count_selected() {
        let mut bm = Bitmap::all_unset(100);
        bm.set(0);
        bm.set(50);
        bm.set(99);
        assert_eq!(count_selected(&bm), 3);
    }

    #[test]
    fn test_filter_gt_f64() {
        let data = [1.0f64, 5.5, 10.0, 3.0];
        let mut result = vec![0u8; 4];
        filter_gt_f64(&data, 5.0, &mut result);
        assert_eq!(result, vec![0, 1, 1, 0]);
    }

    #[test]
    fn test_filter_lt_f64() {
        let data = [1.0f64, 5.5, 10.0, 3.0];
        let mut result = vec![0u8; 4];
        filter_lt_f64(&data, 5.0, &mut result);
        assert_eq!(result, vec![1, 0, 0, 1]);
    }

    #[test]
    fn test_filter_le_f64() {
        let data = [1.0f64, 5.0, 10.0, 3.0];
        let mut result = vec![0u8; 4];
        filter_le_f64(&data, 5.0, &mut result);
        assert_eq!(result, vec![1, 1, 0, 1]);
    }

    #[test]
    fn test_filter_ne_f64() {
        let data = [1.0f64, 5.0, 5.0, 3.0];
        let mut result = vec![0u8; 4];
        filter_ne_f64(&data, 5.0, &mut result);
        assert_eq!(result, vec![1, 0, 0, 1]);
    }

    #[test]
    fn test_filter_ne_i64() {
        let data = [1, 5, 5, 3, 5];
        let mut result = vec![0u8; 5];
        filter_ne_i64(&data, 5, &mut result);
        assert_eq!(result, vec![1, 0, 0, 1, 0]);
    }

    #[test]
    fn test_dict_broadcast() {
        // 3 dict entries: code 0 matches, code 1 doesn't, code 2 matches
        let codes = [0u16, 1, 2, 0, 1, 2, 0];
        let match_table = [1u8, 0, 1];
        let mut result = vec![0u8; 7];
        dict_broadcast(&codes, &match_table, &mut result);
        assert_eq!(result, vec![1, 0, 1, 1, 0, 1, 1]);
    }
}

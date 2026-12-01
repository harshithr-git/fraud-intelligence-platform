-- =====================================================
-- DATA MODELLING EDA: raw_* tables (IEEE-CIS), final version
-- Run each query separately (select it, then Run on selection)
-- =====================================================


-- 0. COLUMN TYPES SUMMARY: how many columns of each data type per table.
-- Decision: if almost everything is text, the raw tables were loaded untyped,
-- so define properly typed tables for Silver instead of trusting these.
SELECT table_name, data_type, COUNT(*) AS n_columns
FROM information_schema.columns
WHERE table_schema = 'public'
GROUP BY table_name, data_type
ORDER BY table_name, n_columns DESC;


-- 1A. GRAIN CHECK: total rows vs unique TransactionID vs null IDs, all 4 raw tables.
-- Decision: if total = unique and nulls = 0, TransactionID can be the primary key.
SELECT 'train_txn' AS tbl, COUNT(*) AS total_rows,
       COUNT(DISTINCT "TransactionID") AS unique_ids,
       COUNT(*) FILTER (WHERE "TransactionID" IS NULL) AS null_ids
FROM raw_train_transactions
UNION ALL
SELECT 'test_txn', COUNT(*), COUNT(DISTINCT "TransactionID"),
       COUNT(*) FILTER (WHERE "TransactionID" IS NULL)
FROM raw_test_transactions
UNION ALL
SELECT 'train_id', COUNT(*), COUNT(DISTINCT "TransactionID"),
       COUNT(*) FILTER (WHERE "TransactionID" IS NULL)
FROM raw_train_identity
UNION ALL
SELECT 'test_id', COUNT(*), COUNT(DISTINCT "TransactionID"),
       COUNT(*) FILTER (WHERE "TransactionID" IS NULL)
FROM raw_test_identity;


-- 2A. ORPHAN CHECK: identity rows with no matching transaction.
-- Decision: should be 0. If so, identity can safely have a foreign key to transactions.
SELECT COUNT(*) AS orphan_identity
FROM raw_train_identity i
LEFT JOIN raw_train_transactions t ON t."TransactionID" = i."TransactionID"
WHERE t."TransactionID" IS NULL;


-- 2B. COVERAGE: share of transactions that have an identity row.
-- Decision: confirms identity is optional (1 transaction to 0-or-1 identity).
-- Your result: 590540 / 144233 / 24.42 (already done)
SELECT COUNT(*) AS total_txn,
       COUNT(i."TransactionID") AS with_identity,
       ROUND(100.0 * COUNT(i."TransactionID") / COUNT(*), 2) AS pct_with_identity
FROM raw_train_transactions t
LEFT JOIN raw_train_identity i ON i."TransactionID" = t."TransactionID";


-- 2C. FRAUD RATE by identity presence (isFraud cast to int).
-- Decision: if the rates differ a lot, has_identity is a useful Gold feature.
SELECT (i."TransactionID" IS NOT NULL) AS has_identity,
       COUNT(*) AS n,
       ROUND(100.0 * AVG(t."isFraud"::int), 2) AS fraud_pct
FROM raw_train_transactions t
LEFT JOIN raw_train_identity i ON i."TransactionID" = t."TransactionID"
GROUP BY 1;


-- 3A. TRAIN/TEST OVERLAP: IDs that appear in both splits.
-- Decision: should be 0. Anything else means leakage.
SELECT COUNT(*) AS overlapping_ids
FROM raw_train_transactions a
JOIN raw_test_transactions b USING ("TransactionID");


-- 3B. TIME RANGES of train vs test (cast to numeric so MIN/MAX are not alphabetical).
-- Decision: if test starts after train ends, use time-based validation, never random splits.
SELECT 'train' AS split,
       MIN("TransactionDT"::numeric) AS min_dt, MAX("TransactionDT"::numeric) AS max_dt,
       MIN("TransactionID"::numeric) AS min_id, MAX("TransactionID"::numeric) AS max_id
FROM raw_train_transactions
UNION ALL
SELECT 'test',
       MIN("TransactionDT"::numeric), MAX("TransactionDT"::numeric),
       MIN("TransactionID"::numeric), MAX("TransactionID"::numeric)
FROM raw_test_transactions;


-- 4A. MISSING % PER COLUMN (5% sample; counts NULL, '', 'NaN', 'nan', 'None' as missing).
-- Decision: columns above ~90% missing are candidates to drop or keep only as an is_missing flag.
-- Use BERNOULLI instead of SYSTEM for a more even sample.
SELECT j.key AS column_name,
       ROUND(100.0 * COUNT(*) FILTER (
           WHERE j.value = 'null'::jsonb
              OR (j.value #>> '{}') IN ('', 'NaN', 'nan', 'None', 'null')
       ) / COUNT(*), 2) AS missing_pct
FROM raw_train_transactions t TABLESAMPLE BERNOULLI (5),
     LATERAL jsonb_each(to_jsonb(t)) j
GROUP BY j.key
ORDER BY missing_pct DESC;


-- 4B. CARDINALITY of categorical columns.
-- Decision: low cardinality can be categorical or a lookup table;
-- high cardinality (DeviceInfo) is not worth normalising into a dimension table.
-- Note: if missing is stored as 'NaN' text, each count is the real count + 1.
SELECT 'ProductCD' AS col, COUNT(DISTINCT "ProductCD") AS distinct_vals FROM raw_train_transactions
UNION ALL SELECT 'card4', COUNT(DISTINCT card4) FROM raw_train_transactions
UNION ALL SELECT 'card6', COUNT(DISTINCT card6) FROM raw_train_transactions
UNION ALL SELECT 'P_emaildomain', COUNT(DISTINCT "P_emaildomain") FROM raw_train_transactions
UNION ALL SELECT 'DeviceType', COUNT(DISTINCT "DeviceType") FROM raw_train_identity
UNION ALL SELECT 'DeviceInfo', COUNT(DISTINCT "DeviceInfo") FROM raw_train_identity;


-- 4B-check. How is "missing" actually stored? Value counts for two categorical columns.
-- Decision: if you see 'NaN' or '' with a big count, Silver needs NULLIF(col, 'NaN') cleaning.
SELECT 'card4' AS col, card4 AS val, COUNT(*) AS n
FROM raw_train_transactions GROUP BY card4
UNION ALL
SELECT 'P_emaildomain', "P_emaildomain", COUNT(*)
FROM raw_train_transactions GROUP BY "P_emaildomain"
ORDER BY col, n DESC;


-- 4C. NUMERIC RANGES (cast to numeric).
-- Decision: picks INTEGER vs BIGINT, and the NUMERIC(12,2) precision for amounts.
SELECT MIN("TransactionAmt"::numeric) AS min_amt, MAX("TransactionAmt"::numeric) AS max_amt,
       MIN("TransactionDT"::numeric) AS min_dt, MAX("TransactionDT"::numeric) AS max_dt,
       MIN(card1::numeric) AS min_card1, MAX(card1::numeric) AS max_card1
FROM raw_train_transactions;


-- 6A. CONSTRAINTS: actual PK/FK/UNIQUE constraints and their columns, per table.
SELECT tc.table_name, tc.constraint_type, tc.constraint_name,
       string_agg(kcu.column_name, ', ') AS columns
FROM information_schema.table_constraints tc
LEFT JOIN information_schema.key_column_usage kcu
  ON tc.constraint_schema = kcu.constraint_schema
 AND tc.constraint_name = kcu.constraint_name
 AND tc.table_name = kcu.table_name
WHERE tc.table_schema = 'public'
GROUP BY tc.table_name, tc.constraint_type, tc.constraint_name
ORDER BY tc.table_name;


-- 6B. IDENTITY COLUMN NAMES: train uses id_01, test may use id-01 (hyphen).
-- Decision: if the names differ between the two tables, fix it before any union or feature code.
SELECT table_name, column_name
FROM information_schema.columns
WHERE table_schema = 'public'
  AND table_name IN ('raw_train_identity', 'raw_test_identity')
  AND column_name LIKE 'id%01'
ORDER BY table_name;
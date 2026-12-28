-- 1. Record counts in both attribute tables
SELECT
    'B_ATTRIBUTE' AS table_name,
    COUNT(*) AS total_records,
    COUNT(DISTINCT b2) AS distinct_party_ids
FROM
    `banking-data-pipeline-518103.bnk_transform.t_bnk_b_attribute`
WHERE
    reporting_date = DATE '2026-12-31'
    AND mkz = '003'
    AND src = 'IN'

UNION ALL

SELECT
    'C_ATTRIBUTE' AS table_name,
    COUNT(*) AS total_records,
    COUNT(DISTINCT c2b) AS distinct_account_numbers
FROM
    `banking-data-pipeline-518103.bnk_transform.t_bnk_c_attribute`
WHERE
    reporting_date = DATE '2026-12-31'
    AND mkz = '003'
    AND src = 'IN';


-- 2. Check whether every Account has a corresponding Partner
SELECT
    COUNT(*) AS total_accounts,
    COUNTIF(b.b2 IS NOT NULL) AS matched_accounts,
    COUNTIF(b.b2 IS NULL) AS unmatched_accounts
FROM
    `banking-data-pipeline-518103.bnk_transform.t_bnk_c_attribute` c
LEFT JOIN
    `banking-data-pipeline-518103.bnk_transform.t_bnk_b_attribute` b
ON
    c.c2a = b.b2
    AND b.reporting_date = c.reporting_date
    AND b.mkz = c.mkz
    AND b.src = c.src
WHERE
    c.reporting_date = DATE '2026-12-31'
    AND c.mkz = '003'
    AND c.src = 'IN';


-- 3. Check how many Partners have multiple Accounts
SELECT
    COUNT(*) AS partners_with_multiple_accounts
FROM (
    SELECT
        c2a,
        COUNT(*) AS account_count
    FROM
        `banking-data-pipeline-518103.bnk_transform.t_bnk_c_attribute`
    WHERE
        reporting_date = DATE '2026-12-31'
        AND mkz = '003'
        AND src = 'IN'
    GROUP BY c2a
    HAVING COUNT(*) > 1
);
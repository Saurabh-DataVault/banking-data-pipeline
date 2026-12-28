
-- =========================================================
-- B_ATTRIBUTE TRANSFORMATION
-- =========================================================

DECLARE p_reporting_date DATE DEFAULT DATE '2026-12-31';
DECLARE p_mkz STRING DEFAULT '003';


-- =========================================================
-- STEP 1: READ PARTNER SOURCE DATA
-- =========================================================

CREATE TEMP TABLE partner_source AS

SELECT
    *,

    COUNT(*) OVER (
        PARTITION BY party_id
    ) AS party_count

FROM
    `banking-data-pipeline-518103.bnk_staging.t_bnk_stg_base_b`

WHERE
    reporting_date = p_reporting_date
    AND mkz = p_mkz
    AND src = 'BASE_B';


-- =========================================================
-- STEP 2: IDENTIFY VALID AND REJECTED RECORDS
-- =========================================================

CREATE TEMP TABLE b_attribute_evaluated AS

SELECT

    *,

    NULLIF(

        ARRAY_TO_STRING(

            ARRAY(

                SELECT reason

                FROM UNNEST([

                    CASE
                        WHEN party_id IS NULL
                            OR TRIM(party_id) = ''
                        THEN 'MISSING_PARTY_ID'
                    END,

                    CASE
                        WHEN party_id IS NOT NULL
                            AND TRIM(party_id) != ''
                            AND party_count > 1
                        THEN 'DUPLICATE_PARTY_ID'
                    END

                ]) AS reason

                WHERE reason IS NOT NULL

            ),

            '; '

        ),

        ''

    ) AS rejection_reason

FROM partner_source;


-- =========================================================
-- STEP 3: START TRANSACTION
-- =========================================================

BEGIN TRANSACTION;


-- =========================================================
-- STEP 4: DELETE PREVIOUS VALID RECORDS
-- =========================================================

DELETE FROM
    `banking-data-pipeline-518103.bnk_transform.t_bnk_b_attribute`

WHERE
    reporting_date = p_reporting_date
    AND mkz = p_mkz
    AND src = 'IN';


-- =========================================================
-- STEP 5: DELETE PREVIOUS REJECTED RECORDS
-- =========================================================

DELETE FROM
    `banking-data-pipeline-518103.bnk_transform.t_bnk_b_attribute_reject`

WHERE
    reporting_date = p_reporting_date
    AND mkz = p_mkz
    AND src = 'BASE_B';


-- =========================================================
-- STEP 6: INSERT VALID B_ATTRIBUTE RECORDS
-- =========================================================

INSERT INTO
    `banking-data-pipeline-518103.bnk_transform.t_bnk_b_attribute`
(
    b1,
    b2,
    b3,
    b4,
    b5,
    b6,
    b7,
    b8,
    b9,
    b10,
    b11,
    b12,
    b13,
    b14,
    b15,
    flg_guardian_cust,
    sub_src,
    reporting_date,
    mkz,
    src
)

SELECT

    'B' AS b1,

    party_id AS b2,

    title AS b3,

    first_name AS b4,

    last_name AS b5,

    community_name AS b6,

    org_name AS b7,

    country AS b8,

    place AS b9,

    postal_code AS b10,

    address AS b11,

    birth_date AS b12,

    contact_method AS b13,

    CASE
        WHEN UPPER(TRIM(country)) IN ('INDIA', 'IN')
            THEN 'IN'
        ELSE 'non-IN'
    END AS b14,

    b15 AS b15,

    flag_guardian_cust AS flg_guardian_cust,

    CAST(NULL AS STRING) AS sub_src,

    reporting_date,

    '003' AS mkz,

    'IN' AS src

FROM
    b_attribute_evaluated

WHERE
    rejection_reason IS NULL;


-- =========================================================
-- STEP 7: INSERT REJECTED PARTNER RECORDS
-- =========================================================

INSERT INTO
    `banking-data-pipeline-518103.bnk_transform.t_bnk_b_attribute_reject`
(
    party_id,
    title,
    first_name,
    last_name,
    community_name,
    org_name,
    address,
    postal_code,
    place,
    country,
    birth_date,
    flag_guardian_cust,
    contact_method,
    b15,
    reporting_date,
    mkz,
    src,
    insert_timestamp,
    rejection_reason,
    rejection_timestamp
)

SELECT

    party_id,
    title,
    first_name,
    last_name,
    community_name,
    org_name,
    address,
    postal_code,
    place,
    country,
    birth_date,
    flag_guardian_cust,
    contact_method,
    b15,
    reporting_date,
    mkz,
    src,
    insert_timestamp,
    rejection_reason,
    CAST(CURRENT_TIMESTAMP() AS STRING)

FROM
    b_attribute_evaluated

WHERE
    rejection_reason IS NOT NULL;


-- =========================================================
-- STEP 8: COMMIT TRANSACTION
-- =========================================================

COMMIT TRANSACTION;


-- =========================================================
-- STEP 9: DISPLAY PROCESSING SUMMARY
-- =========================================================

SELECT

    'VALID' AS record_status,

    COUNT(*) AS record_count

FROM
    `banking-data-pipeline-518103.bnk_transform.t_bnk_b_attribute`

WHERE
    reporting_date = p_reporting_date
    AND mkz = p_mkz
    AND src = 'IN'

UNION ALL

SELECT

    'REJECTED' AS record_status,

    COUNT(*) AS record_count

FROM
    `banking-data-pipeline-518103.bnk_transform.t_bnk_b_attribute_reject`

WHERE
    reporting_date = p_reporting_date
    AND mkz = p_mkz
    AND src = 'BASE_B';

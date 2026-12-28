
-- =========================================================
-- C_ATTRIBUTE TRANSFORMATION
-- =========================================================

DECLARE p_reporting_date DATE DEFAULT DATE '2026-12-31';
DECLARE p_mkz STRING DEFAULT '003';


-- =========================================================
-- STEP 1: PREPARE PARTNER LOOKUP
-- =========================================================

CREATE TEMP TABLE partner_lookup AS

SELECT
    party_id,
    COUNT(*) AS partner_count

FROM
    `banking-data-pipeline-518103.bnk_staging.t_bnk_stg_base_b`

WHERE
    reporting_date = p_reporting_date
    AND mkz = p_mkz
    AND src = 'BASE_B'
    AND party_id IS NOT NULL
    AND TRIM(party_id) != ''

GROUP BY
    party_id;


-- =========================================================
-- STEP 2: PREPARE INTEREST RATE LOOKUP
-- =========================================================

CREATE TEMP TABLE interest_rate_lookup AS

SELECT
    account_type,
    currency,
    COUNT(*) AS rate_count,
    MAX(interest_rate) AS interest_rate

FROM
    `banking-data-pipeline-518103.bnk_reference.t_account_interest_rate`

WHERE
    effective_from <= p_reporting_date
    AND (
        effective_to IS NULL
        OR effective_to >= p_reporting_date
    )

GROUP BY
    account_type,
    currency;


-- =========================================================
-- STEP 3: CALCULATE ACCOUNT CLOSING BALANCES
-- =========================================================

CREATE TEMP TABLE account_balance_lookup AS

SELECT
    account_no,

    SUM(
        CASE
            WHEN transaction_type = 'CREDIT'
                THEN transaction_amount

            WHEN transaction_type = 'DEBIT'
                THEN -transaction_amount

            ELSE 0
        END
    ) AS closing_balance

FROM
    `banking-data-pipeline-518103.bnk_staging.t_bnk_stg_account_transaction`

WHERE
    reporting_date = p_reporting_date
    AND mkz = p_mkz
    AND src = 'IN'

GROUP BY
    account_no;


-- =========================================================
-- STEP 4: IDENTIFY DUPLICATE ACCOUNT NUMBERS
-- =========================================================

CREATE TEMP TABLE account_source AS

SELECT
    *,

    COUNT(*) OVER (
        PARTITION BY account_no
    ) AS account_count

FROM
    `banking-data-pipeline-518103.bnk_staging.t_bnk_stg_base_c`

WHERE
    reporting_date = p_reporting_date
    AND mkz = p_mkz
    AND src = 'BASE_C';


-- =========================================================
-- STEP 5: JOIN SOURCE AND REFERENCE DATA
-- =========================================================

CREATE TEMP TABLE c_attribute_evaluated AS

WITH joined_data AS (

    SELECT

        a.*,

        COALESCE(p.partner_count, 0) AS partner_count,

        COALESCE(r.rate_count, 0) AS rate_count,

        r.interest_rate,

        b.closing_balance

    FROM account_source a

    LEFT JOIN partner_lookup p
        ON a.party_id = p.party_id

    LEFT JOIN interest_rate_lookup r
        ON a.account_type = r.account_type
        AND a.currency = r.currency

    LEFT JOIN account_balance_lookup b
        ON a.account_no = b.account_no

)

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
                        WHEN account_no IS NULL
                            OR TRIM(account_no) = ''
                        THEN 'MISSING_ACCOUNT_NO'
                    END,

                    CASE
                        WHEN party_id IS NOT NULL
                            AND TRIM(party_id) != ''
                            AND partner_count = 0
                        THEN 'PARTNER_NOT_FOUND'
                    END,

                    CASE
                        WHEN partner_count > 1
                        THEN 'DUPLICATE_PARTNER_RECORD'
                    END,

                    CASE
                        WHEN account_no IS NOT NULL
                            AND TRIM(account_no) != ''
                            AND account_count > 1
                        THEN 'DUPLICATE_ACCOUNT_NO'
                    END,

                    CASE
                        WHEN rate_count = 0
                        THEN 'INTEREST_RATE_NOT_FOUND'
                    END,

                    CASE
                        WHEN rate_count > 1
                        THEN 'MULTIPLE_EFFECTIVE_INTEREST_RATES'
                    END,

                    CASE
                        WHEN closing_balance IS NULL
                        THEN 'ACCOUNT_BALANCE_NOT_FOUND'
                    END

                ]) AS reason

                WHERE reason IS NOT NULL

            ),

            '; '

        ),

        ''

    ) AS rejection_reason

FROM joined_data;


-- =========================================================
-- STEP 6: REPLACE EXISTING VALID AND REJECTED RECORDS
-- =========================================================

BEGIN TRANSACTION;


-- Remove previous valid output for this reporting scope.

DELETE FROM
    `banking-data-pipeline-518103.bnk_transform.t_bnk_c_attribute`

WHERE
    reporting_date = p_reporting_date
    AND mkz = p_mkz
    AND src = 'IN';


-- Remove previous rejected output for this reporting scope.

DELETE FROM
    `banking-data-pipeline-518103.bnk_transform.t_bnk_c_attribute_reject`

WHERE
    reporting_date = p_reporting_date
    AND mkz = p_mkz
    AND src = 'BASE_C';


-- =========================================================
-- STEP 7: INSERT VALID C_ATTRIBUTE RECORDS
-- =========================================================

INSERT INTO
    `banking-data-pipeline-518103.bnk_transform.t_bnk_c_attribute`
(

    c1,
    c2a,
    c2b,
    c3,
    c4,
    c5,
    c6,
    c7,
    c8,
    c9,
    c10,
    c11,
    c12,
    c13,
    c14,
    c15,
    c16,
    c17,
    c18,
    c19,
    flag_guardian,
    src_key,
    sub_src,
    reporting_date,
    mkz,
    src

)

SELECT

    'C' AS c1,

    party_id AS c2a,

    account_no AS c2b,

    accountopen_date AS c3,

    account_type AS c4,

    interest_date AS c5,

    renewal_date AS c6,

    currencyexrate AS c7,

    maturity_date AS c8,

    lastintpayment_date AS c9,

    flag_beneficiary AS c10,

    flag_maturity AS c11,

    flag_overdue AS c12,

    termination_amount AS c13,

    termination_date AS c14,

    currency AS c15,

    branch_code AS c16,

    branch AS c17,

    CAST(interest_rate AS STRING) AS c18,

    CAST(closing_balance AS STRING) AS c19,

    flag_guardianaccount AS flag_guardian,

    branch AS src_key,

    CAST(NULL AS STRING) AS sub_src,

    reporting_date,

    '003' AS mkz,

    'IN' AS src

FROM
    c_attribute_evaluated

WHERE
    rejection_reason IS NULL;


-- =========================================================
-- STEP 8: INSERT REJECTED ACCOUNT RECORDS
-- =========================================================

INSERT INTO
    `banking-data-pipeline-518103.bnk_transform.t_bnk_c_attribute_reject`
(
    party_id,
    account_no,
    accountopen_date,
    account_type,
    interest_date,
    renewal_date,
    currencyexrate,
    flag_beneficiary,
    flag_guardianaccount,
    flag_maturity,
    flag_overdue,
    maturity_date,
    lastintpayment_date,
    termination_amount,
    termination_date,
    src_key,
    currency,
    branch_code,
    branch,
    reporting_date,
    mkz,
    src,
    insert_timestamp,
    rejection_reason,
    rejection_timestamp
)

SELECT
    party_id,
    account_no,
    accountopen_date,
    account_type,
    interest_date,
    renewal_date,
    currencyexrate,
    flag_beneficiary,
    flag_guardianaccount,
    flag_maturity,
    flag_overdue,
    maturity_date,
    lastintpayment_date,
    termination_amount,
    termination_date,
    src_key,
    currency,
    branch_code,
    branch,
    reporting_date,
    mkz,
    src,
    insert_timestamp,
    rejection_reason,
    CAST(CURRENT_TIMESTAMP() AS STRING)

FROM
    c_attribute_evaluated

WHERE
    rejection_reason IS NOT NULL;


COMMIT TRANSACTION;


-- =========================================================
-- STEP 9: DISPLAY PROCESSING SUMMARY
-- =========================================================

SELECT

    'VALID' AS record_status,

    COUNT(*) AS record_count

FROM
    `banking-data-pipeline-518103.bnk_transform.t_bnk_c_attribute`

WHERE
    reporting_date = p_reporting_date
    AND mkz = p_mkz
    AND src = 'IN'

UNION ALL

SELECT

    'REJECTED' AS record_status,

    COUNT(*) AS record_count

FROM
    `banking-data-pipeline-518103.bnk_transform.t_bnk_c_attribute_reject`

WHERE
    reporting_date = p_reporting_date
    AND mkz = p_mkz
    AND src = 'BASE_C';

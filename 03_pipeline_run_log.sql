-- EXECUTION ORDER: 03, after 02_bronze-tables.sql and before 04 pipes.
-- Python ingestion or Silver/Gold refresh procedures.
-- 00 creates PIPELINE_RUN_LOG. This script upgrades legacy run-log columns
-- and creates PIPELINE_FILE_AUDIT plus Snowpipe audit synchronization.

USE DATABASE WOODWORKS_DB;
USE SCHEMA CONTROL;
USE WAREHOUSE WOODWORKS_WH;

-- Upgrade existing development tables without dropping prior run history.
ALTER TABLE WOODWORKS_DB.CONTROL.PIPELINE_RUN_LOG
    ADD COLUMN IF NOT EXISTS SOURCE_NAME VARCHAR(255);
ALTER TABLE WOODWORKS_DB.CONTROL.PIPELINE_RUN_LOG
    ADD COLUMN IF NOT EXISTS FILE_NAME VARCHAR(1000);

CREATE TABLE IF NOT EXISTS WOODWORKS_DB.CONTROL.PIPELINE_FILE_AUDIT (
    AUDIT_ID        VARCHAR(32) NOT NULL,
    PIPELINE_NAME   VARCHAR(100) NOT NULL,
    SOURCE_NAME     VARCHAR(255) NOT NULL,
    FILE_NAME       VARCHAR(1000) NOT NULL,
    START_TIME      TIMESTAMP_NTZ,
    END_TIME        TIMESTAMP_NTZ,
    STATUS          VARCHAR(20) NOT NULL,
    ROWS_READ       NUMBER(18, 0) DEFAULT 0,
    ROWS_INSERTED   NUMBER(18, 0) DEFAULT 0,
    ROWS_REJECTED   NUMBER(18, 0) DEFAULT 0,
    ERROR_MESSAGE   VARCHAR(4000),
    CREATED_AT      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),

    CONSTRAINT PK_PIPELINE_FILE_AUDIT PRIMARY KEY (AUDIT_ID),
    CONSTRAINT CHK_PIPELINE_FILE_AUDIT_STATUS
        CHECK (STATUS IN ('RUNNING', 'SUCCESS', 'FAILED'))
);

CREATE OR REPLACE PROCEDURE
    WOODWORKS_DB.CONTROL.SP_SYNC_SNOWPIPE_FILE_AUDIT()
RETURNS NUMBER
LANGUAGE SQL
EXECUTE AS OWNER
AS
$$
DECLARE
    V_ROWS_MERGED NUMBER(18, 0) DEFAULT 0;
BEGIN
    MERGE INTO WOODWORKS_DB.CONTROL.PIPELINE_FILE_AUDIT AS TARGET
    USING (
        SELECT
            MD5(
                SOURCE_NAME || '|' || FILE_NAME || '|'
                || LAST_LOAD_TIME::VARCHAR
            ) AS AUDIT_ID,
            'SNOWPIPE_LOAD' AS PIPELINE_NAME,
            SOURCE_NAME,
            FILE_NAME,
            LAST_LOAD_TIME AS END_TIME,
            CASE
                WHEN COPY_STATUS IN ('Loaded', 'Load skipped') THEN 'SUCCESS'
                ELSE 'FAILED'
            END AS STATUS,
            COALESCE(ROW_PARSED, 0) AS ROWS_READ,
            COALESCE(ROW_COUNT, 0) AS ROWS_INSERTED,
            COALESCE(ERROR_COUNT, 0) AS ROWS_REJECTED,
            LEFT(FIRST_ERROR_MESSAGE, 4000) AS ERROR_MESSAGE
        FROM (
            SELECT
                'ANAPLAN_RMCPNL' AS SOURCE_NAME,
                FILE_NAME,
                LAST_LOAD_TIME,
                STATUS AS COPY_STATUS,
                ROW_PARSED,
                ROW_COUNT,
                ERROR_COUNT,
                FIRST_ERROR_MESSAGE
            FROM TABLE(WOODWORKS_DB.INFORMATION_SCHEMA.COPY_HISTORY(
                TABLE_NAME => 'WOODWORKS_DB.BRONZE.ANAPLAN_RMCPNL',
                START_TIME => DATEADD('DAY', -14, CURRENT_TIMESTAMP())
            ))

            UNION ALL

            SELECT
                'DELIVERY_NOTES',
                FILE_NAME,
                LAST_LOAD_TIME,
                STATUS,
                ROW_PARSED,
                ROW_COUNT,
                ERROR_COUNT,
                FIRST_ERROR_MESSAGE
            FROM TABLE(WOODWORKS_DB.INFORMATION_SCHEMA.COPY_HISTORY(
                TABLE_NAME => 'WOODWORKS_DB.BRONZE.DELIVERY_NOTES',
                START_TIME => DATEADD('DAY', -14, CURRENT_TIMESTAMP())
            ))

            UNION ALL

            SELECT
                'MIXDESIGN_COST_DAILY',
                FILE_NAME,
                LAST_LOAD_TIME,
                STATUS,
                ROW_PARSED,
                ROW_COUNT,
                ERROR_COUNT,
                FIRST_ERROR_MESSAGE
            FROM TABLE(WOODWORKS_DB.INFORMATION_SCHEMA.COPY_HISTORY(
                TABLE_NAME => 'WOODWORKS_DB.BRONZE.MIXDESIGN_COST_DAILY',
                START_TIME => DATEADD('DAY', -14, CURRENT_TIMESTAMP())
            ))

            UNION ALL

            SELECT
                'SAP_CASH_CONTRACT',
                FILE_NAME,
                LAST_LOAD_TIME,
                STATUS,
                ROW_PARSED,
                ROW_COUNT,
                ERROR_COUNT,
                FIRST_ERROR_MESSAGE
            FROM TABLE(WOODWORKS_DB.INFORMATION_SCHEMA.COPY_HISTORY(
                TABLE_NAME => 'WOODWORKS_DB.BRONZE.SAP_CASH_CONTRACT',
                START_TIME => DATEADD('DAY', -14, CURRENT_TIMESTAMP())
            ))

            UNION ALL

            SELECT
                'SAP_INV_COST',
                FILE_NAME,
                LAST_LOAD_TIME,
                STATUS,
                ROW_PARSED,
                ROW_COUNT,
                ERROR_COUNT,
                FIRST_ERROR_MESSAGE
            FROM TABLE(WOODWORKS_DB.INFORMATION_SCHEMA.COPY_HISTORY(
                TABLE_NAME => 'WOODWORKS_DB.BRONZE.SAP_INV_COST',
                START_TIME => DATEADD('DAY', -14, CURRENT_TIMESTAMP())
            ))

            UNION ALL

            SELECT
                'SAP_INV_REV',
                FILE_NAME,
                LAST_LOAD_TIME,
                STATUS,
                ROW_PARSED,
                ROW_COUNT,
                ERROR_COUNT,
                FIRST_ERROR_MESSAGE
            FROM TABLE(WOODWORKS_DB.INFORMATION_SCHEMA.COPY_HISTORY(
                TABLE_NAME => 'WOODWORKS_DB.BRONZE.SAP_INV_REV',
                START_TIME => DATEADD('DAY', -14, CURRENT_TIMESTAMP())
            ))

            UNION ALL

            SELECT
                'SF_ACCOUNT',
                FILE_NAME,
                LAST_LOAD_TIME,
                STATUS,
                ROW_PARSED,
                ROW_COUNT,
                ERROR_COUNT,
                FIRST_ERROR_MESSAGE
            FROM TABLE(WOODWORKS_DB.INFORMATION_SCHEMA.COPY_HISTORY(
                TABLE_NAME => 'WOODWORKS_DB.BRONZE.SF_ACCOUNT',
                START_TIME => DATEADD('DAY', -14, CURRENT_TIMESTAMP())
            ))

            UNION ALL

            SELECT
                'SF_SUBSCRIPTION',
                FILE_NAME,
                LAST_LOAD_TIME,
                STATUS,
                ROW_PARSED,
                ROW_COUNT,
                ERROR_COUNT,
                FIRST_ERROR_MESSAGE
            FROM TABLE(WOODWORKS_DB.INFORMATION_SCHEMA.COPY_HISTORY(
                TABLE_NAME => 'WOODWORKS_DB.BRONZE.SF_SUBSCRIPTION',
                START_TIME => DATEADD('DAY', -14, CURRENT_TIMESTAMP())
            ))
        )
    ) AS SOURCE
    ON TARGET.AUDIT_ID = SOURCE.AUDIT_ID
    WHEN NOT MATCHED THEN INSERT (
        AUDIT_ID,
        PIPELINE_NAME,
        SOURCE_NAME,
        FILE_NAME,
        START_TIME,
        END_TIME,
        STATUS,
        ROWS_READ,
        ROWS_INSERTED,
        ROWS_REJECTED,
        ERROR_MESSAGE
    ) VALUES (
        SOURCE.AUDIT_ID,
        SOURCE.PIPELINE_NAME,
        SOURCE.SOURCE_NAME,
        SOURCE.FILE_NAME,
        NULL,
        SOURCE.END_TIME,
        SOURCE.STATUS,
        SOURCE.ROWS_READ,
        SOURCE.ROWS_INSERTED,
        SOURCE.ROWS_REJECTED,
        SOURCE.ERROR_MESSAGE
    );

    V_ROWS_MERGED := SQLROWCOUNT;
    RETURN V_ROWS_MERGED;
END;
$$;

CREATE OR REPLACE VIEW WOODWORKS_DB.CONTROL.V_PIPELINE_RUN_AUDIT AS
SELECT
    RUN_ID AS AUDIT_ID,
    PIPELINE_NAME,
    SOURCE_NAME,
    FILE_NAME,
    STARTED_AT AS START_TIME,
    COMPLETED_AT AS END_TIME,
    STATUS,
    ROWS_READ,
    ROWS_INSERTED,
    ROWS_UPDATED,
    ROWS_REJECTED,
    ERROR_MESSAGE
FROM WOODWORKS_DB.CONTROL.PIPELINE_RUN_LOG;

SELECT * FROM WOODWORKS_DB.CONTROL.PIPELINE_RUN_LOG;
SELECT * FROM WOODWORKS_DB.CONTROL.PIPELINE_FILE_AUDIT;

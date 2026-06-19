-- Runs as SYSDBA via gvenzl init; default container is CDB$ROOT, switch to the PDB
ALTER SESSION SET CONTAINER = XEPDB1;

-- DecisionDB already created by gvenzl (APP_USER env var); just grant what we need
GRANT CREATE TABLE, CREATE ANY INDEX TO DecisionDB;
ALTER USER DecisionDB QUOTA UNLIMITED ON USERS;

-- Table for drop/rename simulation
CREATE TABLE DecisionDB.DROP_MAIN (
    id          NUMBER,
    name        VARCHAR2(100),
    department  VARCHAR2(50),
    status      VARCHAR2(10)
);

INSERT /*+ APPEND */ INTO DecisionDB.DROP_MAIN
SELECT ROWNUM, DBMS_RANDOM.STRING('A', 10),
    CASE MOD(ROWNUM,3) WHEN 0 THEN 'HR' WHEN 1 THEN 'IT' ELSE 'Finance' END,
    CASE WHEN ROWNUM = 1000000 THEN 'READY' ELSE NULL END
FROM dual CONNECT BY LEVEL <= 1000000;
COMMIT;

CREATE INDEX DecisionDB.idx_drop_main_dept ON DecisionDB.DROP_MAIN(department);

-- Table for exchange partition simulation
CREATE TABLE DecisionDB.EXCH_MAIN (
    id          NUMBER,
    name        VARCHAR2(100),
    department  VARCHAR2(50),
    status      VARCHAR2(10)
)
PARTITION BY LIST (id) (
    PARTITION p_all VALUES (DEFAULT)
);

INSERT /*+ APPEND */ INTO DecisionDB.EXCH_MAIN
SELECT ROWNUM, DBMS_RANDOM.STRING('A', 10),
    CASE MOD(ROWNUM,3) WHEN 0 THEN 'HR' WHEN 1 THEN 'IT' ELSE 'Finance' END,
    CASE WHEN ROWNUM = 1000000 THEN 'READY' ELSE NULL END
FROM dual CONNECT BY LEVEL <= 1000000;
COMMIT;

-- LOCAL index so it can be swapped atomically with the partition
CREATE INDEX DecisionDB.idx_exch_main_dept ON DecisionDB.EXCH_MAIN(department) LOCAL;

EXIT;

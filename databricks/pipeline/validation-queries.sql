-- SQL queries to test pipeline vs known results

/* Create table for validation queries
    date = Date of query execution
    name = Name of the test
    target = Expected result
    result = Actual result
    pass = True if matches target and test passes */
CREATE TABLE IF NOT EXISTS japan_rail.stations.validations (
    date DATE,
    name STRING,
    target STRING,
    result STRING,
    pass BOOLEAN
);
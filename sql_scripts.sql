-- Script to build test data

drop user if exists data_center
;
CREATE USER 'data_center'@'%' IDENTIFIED BY 'xxxx'
;
GRANT CREATE ON *.* TO 'data_center'@'%'
;
GRANT ALL PRIVILEGES ON *.* TO 'data_center'@'%'
WITH GRANT OPTION
;
FLUSH PRIVILEGES
;

show grants for data_center
;


drop database if EXISTS data_center
;
create database data_center
;
use data_center
;

drop table if exists data_center.etl_uow_config
;
create table data_center.etl_uow_config
(
    uow_id varchar(500),
    table_name varchar(500),
    uow_value timestamp,
    incremental_steps_in_mins int,
    cre_ts timestamp,
    upd_ts timestamp
)
;

drop table if exists data_center.etl_table_dependency_config
;
create table data_center.etl_table_dependency_config
(
    tgt_uow_id varchar(500),
    src_uow_id varchar(500),
    enable_flag boolean,
    src_offset_steps_in_mins int,
    max_retry int,
    cre_ts timestamp,
    upd_ts timestamp
)
;

drop table if exists data_center.etl_table_dependency_check_log
;
create table data_center.etl_table_dependency_check_log
(
    tgt_uow_id varchar(500),
    tgt_uow_value timestamp,
    src_uow_id varchar(500),
    src_uow_value timestamp,
    expect_src_uow_value timestamp,
    ready_flag boolean,
    retry_times int,
    cre_ts timestamp,
    upd_ts timestamp
)
;




truncate table data_center.etl_uow_config
;
insert into data_center.etl_uow_config
(uow_id, table_name, uow_value, incremental_steps_in_mins, cre_ts)
VALUES
('tmgm_datawarehouse.lnd.crm_users_latest', 'tmgm_datawarehouse.lnd.crm_users_latest', str_to_date('2026-06-01 00:00:00', '%Y-%m-%d %H:%i:%s'), 1440, current_timestamp)
;
insert into data_center.etl_uow_config
(uow_id, table_name, uow_value, incremental_steps_in_mins, cre_ts)
VALUES
('tmgm_datawarehouse.lnd.crm_closure', 'tmgm_datawarehouse.lnd.crm_closure', str_to_date('2026-06-01 00:00:00', '%Y-%m-%d %H:%i:%s'), 1440, current_timestamp)
;
insert into data_center.etl_uow_config
(uow_id, table_name, uow_value, incremental_steps_in_mins, cre_ts)
VALUES
('tmgm_datawarehouse.lnd.report_server_trades_closed', 'tmgm_datawarehouse.lnd.report_server_trades_closed', str_to_date('2026-05-30 00:00:00', '%Y-%m-%d %H:%i:%s'), 1440, current_timestamp)
;
insert into data_center.etl_uow_config
(uow_id, table_name, uow_value, incremental_steps_in_mins, cre_ts)
VALUES
('tmgm_datawarehouse.tst.accounting_t_1_equity_report', 'tmgm_datawarehouse.tst.accounting_t_1_equity_report', str_to_date('2026-05-31 00:00:00', '%Y-%m-%d %H:%i:%s'), 1440, current_timestamp)
;
insert into data_center.etl_uow_config
(uow_id, table_name, uow_value, incremental_steps_in_mins, cre_ts)
VALUES
('tmgm_datawarehouse.tst.transactions_report', 'tmgm_datawarehouse.tst.transactions_report', str_to_date('2026-05-31 00:00:00', '%Y-%m-%d %H:%i:%s'), 1440, current_timestamp)
;
insert into data_center.etl_uow_config
(uow_id, table_name, uow_value, incremental_steps_in_mins, cre_ts)
VALUES
('tmgm_datawarehouse.tst.transaction_comment_mapping', 'tmgm_datawarehouse.tst.transaction_comment_mapping', str_to_date('1970-01-01 00:00:01', '%Y-%m-%d %H:%i:%s'), 1440, current_timestamp)
;
insert into data_center.etl_uow_config
(uow_id, table_name, uow_value, incremental_steps_in_mins, cre_ts)
VALUES
('tmgm_datawarehouse.tst.crm_servers', 'tmgm_datawarehouse.tst.crm_servers', str_to_date('1970-01-01 00:00:01', '%Y-%m-%d %H:%i:%s'), 1440, current_timestamp)
;
select * from  data_center.etl_uow_config
;


--
truncate table data_center.etl_table_dependency_config
;
insert into data_center.etl_table_dependency_config
(tgt_uow_id, src_uow_id, enable_flag, src_offset_steps_in_mins, max_retry, cre_ts)
VALUES
('tmgm_datawarehouse.tst.accounting_t_1_equity_report', 'tmgm_datawarehouse.lnd.crm_users_latest', 1, 1440, 999, current_timestamp)
;
insert into data_center.etl_table_dependency_config
(tgt_uow_id, src_uow_id, enable_flag, src_offset_steps_in_mins, max_retry, cre_ts)
VALUES
('tmgm_datawarehouse.tst.accounting_t_1_equity_report', 'tmgm_datawarehouse.lnd.crm_closure', 1, 1440, 999, current_timestamp)
;
insert into data_center.etl_table_dependency_config
(tgt_uow_id, src_uow_id, enable_flag, src_offset_steps_in_mins, max_retry, cre_ts)
VALUES
('tmgm_datawarehouse.tst.accounting_t_1_equity_report', 'tmgm_datawarehouse.lnd.report_server_trades_closed', 1, 1440, 999, current_timestamp)
;
insert into data_center.etl_table_dependency_config
(tgt_uow_id, src_uow_id, enable_flag, src_offset_steps_in_mins, max_retry, cre_ts)
VALUES
('tmgm_datawarehouse.tst.accounting_t_1_equity_report', 'tmgm_datawarehouse.tst.crm_servers', 0, 1440, 999, current_timestamp)
;


insert into data_center.etl_table_dependency_config
(tgt_uow_id, src_uow_id, enable_flag, src_offset_steps_in_mins, max_retry, cre_ts)
VALUES
('tmgm_datawarehouse.tst.transactions_report', 'tmgm_datawarehouse.lnd.report_server_trades_closed', 1, 1440, 3, current_timestamp)
;
insert into data_center.etl_table_dependency_config
(tgt_uow_id, src_uow_id, enable_flag, src_offset_steps_in_mins, max_retry, cre_ts)
VALUES
('tmgm_datawarehouse.tst.transactions_report', 'tmgm_datawarehouse.tst.crm_servers', 0, 1440, 999, current_timestamp)
;
insert into data_center.etl_table_dependency_config
(tgt_uow_id, src_uow_id, enable_flag, src_offset_steps_in_mins, max_retry, cre_ts)
VALUES
('tmgm_datawarehouse.tst.transactions_report', 'tmgm_datawarehouse.tst.transaction_comment_mapping', 0, 1440, 999, current_timestamp)
;
select * from data_center.etl_table_dependency_config
;


SELECT
    dep.tgt_uow_id
    ,tgt_cfg.uow_value as tgt_uow_value
    ,dep.src_uow_id
    ,src_cfg.uow_value as src_uow_value
    ,dep.enable_flag
    ,dep.src_offset_steps_in_mins
    ,case
        when dep.enable_flag = 1 and TIMESTAMPDIFF(MINUTE,  tgt_cfg.uow_value, src_cfg.uow_value) >= dep.src_offset_steps_in_mins then 1
        else 0
     end as meet_flag
from data_center.etl_table_dependency_config dep
inner join data_center.etl_uow_config tgt_cfg
on dep.tgt_uow_id = tgt_cfg.uow_id
left join data_center.etl_uow_config src_cfg
on dep.src_uow_id = src_cfg.uow_id
WHERE tgt_uow_id = 'tmgm_datawarehouse.tst.transactions_report'
AND dep.enable_flag  = 1
;


-- truncate table data_center.etl_table_dependency_check_log
;
insert into  data_center.etl_table_dependency_check_log
(tgt_uow_id, tgt_uow_value, src_uow_id, src_uow_id_value, expect_src_uow_id_value, ready_flag, retry_times, cre_ts)
SELECT
    dep.tgt_uow_id
    ,tgt_cfg.uow_value as tgt_uow_value
    ,dep.src_uow_id
    ,src_cfg.uow_value as src_uow_value
    ,TIMESTAMPADD(MINUTE, dep.src_offset_steps_in_mins, tgt_cfg.uow_value) as expect_src_uow_id_value
    ,case
        when dep.enable_flag = 1 and TIMESTAMPDIFF(MINUTE,  tgt_cfg.uow_value, src_cfg.uow_value) >= dep.src_offset_steps_in_mins then 1
        else 0
     end as ready_flag
    ,1 as retry_times
    ,current_timestamp
from data_center.etl_table_dependency_config dep
inner join data_center.etl_uow_config tgt_cfg
on dep.tgt_uow_id = tgt_cfg.uow_id
left join data_center.etl_uow_config src_cfg
on dep.src_uow_id = src_cfg.uow_id
WHERE tgt_uow_id = 'tmgm_datawarehouse.tst.transactions_report'
AND dep.enable_flag  = 1
;


select * from data_center.etl_uow_config
;

select * from data_center.etl_table_dependency_config
;

select * from data_center.etl_table_dependency_check_log
;

delete from data_center.etl_table_dependency_check_log
WHERE tgt_uow_id = 'tmgm_datawarehouse.tst.accounting_t_1_equity_report'
;

update data_center.etl_uow_config
set uow_value = '2026-05-31 00:00:00'
WHERE uow_id = 'tmgm_datawarehouse.tst.accounting_t_1_equity_report'
;

update data_center.etl_uow_config
set uow_value = '2026-06-02 00:00:00'
WHERE uow_id = 'tmgm_datawarehouse.lnd.crm_users_latest'
;

## Usage

### 1. check dependency
#### 2.1 Use the internal config
```
python -u etl_dependency_handler.py --mode=check --tgt_uow_id="tmgm_datawarehouse.tst.transactions_report"
```

#### 2.2 Change the default UOW setting
```
python -u etl_dependency_handler.py --mode=check --tgt_uow_id="tmgm_datawarehouse.tst.transactions_report" --tgt_uow_value="2026-06-10 00:00:00"
```

#### 2.3 Change the default UOW setting with customized offset
```
python -u etl_dependency_handler.py --mode=check --tgt_uow_id="tmgm_datawarehouse.tst.transactions_report" --tgt_uow_value="2026-06-10 00:00:00" --src_offset_steps_in_mins=2880
```


### 2. update uow value
#### 2.1 default usage
```
python -u etl_dependency_handler.py --mode=update --tgt_uow_id="tmgm_datawarehouse.tst.transactions_report"
```

#### 2.2 with uow value
```
python -u etl_dependency_handler.py --mode=update --tgt_uow_id="tmgm_datawarehouse.tst.transactions_report --tgt_uow_value="2026-06-10 00:00:00"
```

#### 2.2 with uow value and offset
```
python -u etl_dependency_handler.py --mode=update --tgt_uow_id="tmgm_datawarehouse.tst.transactions_report --tgt_uow_value="2026-06-10 00:00:00 --src_offset_steps_in_mins=2880"
```

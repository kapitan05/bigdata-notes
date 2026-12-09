# HBase shell variant of task 3 (no Python needed)
# run: hbase shell -n sensors_hbase.hb 2>&1 | tee hbase_shell_log.txt
# rows = real generator output (sample_data/). Battery zero-padded (byte compare!).

# K3-2 create or replace. -n mode stops at first error, so guard drop
# (shell is JRuby: `list` returns array of table names)
if list.include?('sensor_measurements') then disable 'sensor_measurements'; drop 'sensor_measurements' end
# if the line above errors on your VM: run interactively `disable 't'` + `drop 't'` and delete this line
create 'sensor_measurements', {NAME => 'm', VERSIONS => 3}, {NAME => 'd', VERSIONS => 1}
describe 'sensor_measurements'

# K3-3 insert >= 4 valid rows  (key = sensor#timestamp#event_id)
put 'sensor_measurements', 'S07#2026-12-05 10:40:33#1796467223-408821136-7-3-7',  'm:temperature', '0.7'
put 'sensor_measurements', 'S07#2026-12-05 10:40:33#1796467223-408821136-7-3-7',  'm:humidity', '52.8'
put 'sensor_measurements', 'S07#2026-12-05 10:40:33#1796467223-408821136-7-3-7',  'm:pm25', '68.4'
put 'sensor_measurements', 'S07#2026-12-05 10:40:33#1796467223-408821136-7-3-7',  'd:district', 'Targowek'
put 'sensor_measurements', 'S07#2026-12-05 10:40:33#1796467223-408821136-7-3-7',  'd:battery_level', '026'

put 'sensor_measurements', 'S07#2026-12-05 10:40:33#1796467223-408821136-7-3-29', 'm:temperature', '-3.8'
put 'sensor_measurements', 'S07#2026-12-05 10:40:33#1796467223-408821136-7-3-29', 'm:humidity', '32.2'
put 'sensor_measurements', 'S07#2026-12-05 10:40:33#1796467223-408821136-7-3-29', 'm:pm25', '38.5'
put 'sensor_measurements', 'S07#2026-12-05 10:40:33#1796467223-408821136-7-3-29', 'd:district', 'Targowek'
put 'sensor_measurements', 'S07#2026-12-05 10:40:33#1796467223-408821136-7-3-29', 'd:battery_level', '079'

put 'sensor_measurements', 'S03#2026-12-05 10:40:33#1796467223-408821136-7-3-25', 'm:temperature', '-9.7'
put 'sensor_measurements', 'S03#2026-12-05 10:40:33#1796467223-408821136-7-3-25', 'm:humidity', '85.2'
put 'sensor_measurements', 'S03#2026-12-05 10:40:33#1796467223-408821136-7-3-25', 'm:pm25', '87.0'
put 'sensor_measurements', 'S03#2026-12-05 10:40:33#1796467223-408821136-7-3-25', 'd:district', 'Praga'
put 'sensor_measurements', 'S03#2026-12-05 10:40:33#1796467223-408821136-7-3-25', 'd:battery_level', '086'

put 'sensor_measurements', 'S03#2026-12-05 10:40:33#1796467223-408821136-7-3-66', 'm:temperature', '-9.3'
put 'sensor_measurements', 'S03#2026-12-05 10:40:33#1796467223-408821136-7-3-66', 'm:humidity', '93.3'
put 'sensor_measurements', 'S03#2026-12-05 10:40:33#1796467223-408821136-7-3-66', 'm:pm25', '12.8'
put 'sensor_measurements', 'S03#2026-12-05 10:40:33#1796467223-408821136-7-3-66', 'd:district', 'Praga'
put 'sensor_measurements', 'S03#2026-12-05 10:40:33#1796467223-408821136-7-3-66', 'd:battery_level', '001'

# K3-4 whole table + filter by battery level (< 30 %)
scan 'sensor_measurements'
scan 'sensor_measurements', {FILTER => "SingleColumnValueFilter('d', 'battery_level', <, 'binary:030', true, true)"}

# K3-5 new measurement based on existing record (S07 ...-3-7): copy cells, new key + changed pm25/battery
get 'sensor_measurements', 'S07#2026-12-05 10:40:33#1796467223-408821136-7-3-7'
put 'sensor_measurements', 'S07#2026-12-05 10:45:00#1796467223-408821136-7-3-7-new', 'm:temperature', '0.7'
put 'sensor_measurements', 'S07#2026-12-05 10:45:00#1796467223-408821136-7-3-7-new', 'm:humidity', '52.8'
put 'sensor_measurements', 'S07#2026-12-05 10:45:00#1796467223-408821136-7-3-7-new', 'm:pm25', '75.2'
put 'sensor_measurements', 'S07#2026-12-05 10:45:00#1796467223-408821136-7-3-7-new', 'd:district', 'Targowek'
put 'sensor_measurements', 'S07#2026-12-05 10:45:00#1796467223-408821136-7-3-7-new', 'd:battery_level', '025'

# K3-6 re-read data of selected sensor
scan 'sensor_measurements', {ROWPREFIXFILTER => 'S07#'}
count 'sensor_measurements'
exit

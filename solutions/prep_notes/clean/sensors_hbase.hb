if list.include?('sensor_measurements') then disable 'sensor_measurements'; drop 'sensor_measurements' end
create 'sensor_measurements', {NAME => 'm', VERSIONS => 3}, {NAME => 'd', VERSIONS => 1}
describe 'sensor_measurements'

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

scan 'sensor_measurements'
scan 'sensor_measurements', {FILTER => "SingleColumnValueFilter('d', 'battery_level', <, 'binary:030', true, true)"}

get 'sensor_measurements', 'S07#2026-12-05 10:40:33#1796467223-408821136-7-3-7'
put 'sensor_measurements', 'S07#2026-12-05 10:45:00#1796467223-408821136-7-3-7-new', 'm:temperature', '0.7'
put 'sensor_measurements', 'S07#2026-12-05 10:45:00#1796467223-408821136-7-3-7-new', 'm:humidity', '52.8'
put 'sensor_measurements', 'S07#2026-12-05 10:45:00#1796467223-408821136-7-3-7-new', 'm:pm25', '75.2'
put 'sensor_measurements', 'S07#2026-12-05 10:45:00#1796467223-408821136-7-3-7-new', 'd:district', 'Targowek'
put 'sensor_measurements', 'S07#2026-12-05 10:45:00#1796467223-408821136-7-3-7-new', 'd:battery_level', '025'

scan 'sensor_measurements', {ROWPREFIXFILTER => 'S07#'}
count 'sensor_measurements'
exit

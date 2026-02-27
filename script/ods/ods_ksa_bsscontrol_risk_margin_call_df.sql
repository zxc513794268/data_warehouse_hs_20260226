SELECT 
 id,
    valve_value,
    valve_desc,
    oper_name,
    create_time,
    update_time,
    flag_bit,
    features 
 FROM  bsscontrol.control_valve
 WHERE  1=1
  AND  \$CONDITIONS 
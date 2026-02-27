SELECT 
 \`id\`,
    \`member_id\`,
    \`process_type\`,
    \`process_desc\`,
    \`status\`,
    \`remark\`,
    \`operator_remark\`,
    \`target_type\`,
    \`target_id\`,
    \`latest_id\`,
    \`features\`,
    \`start_time\`,
    \`end_time\`,
    \`sell_client\`,
    \`sell_channel\`,
    \`register_channel\`,
    \`flag_bit\`,
    \`flag_version\`,
    \`created_by\`,
    \`created_time\`,
    \`updated_by\`,
    \`updated_time\` 
 FROM  hs_crm_process.process_info
 WHERE (updated_time >= '{{ ds }}') 
 AND  \$CONDITIONS 
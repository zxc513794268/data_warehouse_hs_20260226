SELECT 
 id,
    member_id,
    related_type,
    related_id,
    id_kind,
    id_no,
    id_card_front,
    id_card_back,
    id_card_address,
    id_no_end_date,
    id_no_date,
    validity_period,
    issuing_authority,
    issue_certificate_place,
    main_flag,
    features,
    features_version,
    status,
    created_by,
    created_time,
    updated_by,
    updated_time,
    birth_date_hijri_str 
 FROM  hs_cif.customer_identity_info
 WHERE  (updated_time >= '{{ ds }}')
  AND  \$CONDITIONS 
package com.fulan.kafka.enumeration;

/**
 * @ENUM SyncTypeEnum
 * @DESCRIPTION 数据同步中位置的标记
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/11/3 16:06
 * @VSERSION 1.0
 **/
public enum SyncTypeEnum {
    SYNC_MARK("sync_mark"),
    SYNC_START("sync_start"),
    FILTER_SUCCESS("filter_success"),
    CONVERTJSON_FAIL("convertjson_fail"),
    SYNC_READY("sync_ready"),
    FOREACH_DATAINFO_ERROR("foreach_datainfo_error"),
    SYNC_KAFKA_CALLBACK_FAIL("sync_kafka_callback_fail"),
    SYNC_KAFKA_UNKNOWN_ERROR("sync_kafka_unknown_error"),
    SYNC_SUCCESS("sync_success");

    private String syncType;

    public String getSyncType() {
        return syncType;
    }

    private SyncTypeEnum(String dataType) {
        this.syncType = dataType;
    }

    public static SyncTypeEnum getSyncTypeEnum(String syncType) {
        for (SyncTypeEnum conditionTypeEnum : SyncTypeEnum.values())
            if (conditionTypeEnum.getSyncType().equals(syncType))
                return conditionTypeEnum;
        return null;
    }

    public static void main(String[] args) {
        String a = SyncTypeEnum.SYNC_KAFKA_UNKNOWN_ERROR.getSyncType();
        System.out.println(a);

        String b = SyncTypeEnum.SYNC_READY.getSyncType();
        System.out.println(b);

        String c = SyncTypeEnum.FOREACH_DATAINFO_ERROR.getSyncType();
        System.out.println(c);

        String d = SyncTypeEnum.SYNC_SUCCESS.getSyncType();
        System.out.println(d);
    }
}


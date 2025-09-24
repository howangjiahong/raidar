package com.fulan.ods.enumeration;


import java.util.stream.Stream;

/**
 * @Author jim
 * @Date 2018/7/12
 * @Time 20:46
 * @Description 主键值变更标记枚举
 */
public enum ChangeEnum {

    /**
     * 防止匹配不到相应枚举，而取值报空指针异常
     */
    NORMAL("normal"),
    /**
     * 用于兼容以前版本的主键值变更标记
     */
    RK_CHANGE("change"),
    /**
     * Message表主键值变更
     */
    MESSAGE_CHANGE("message"),
    /**
     * 索引表主键值变更
     */
    INDEX_CHANGE("index"),
    /**
     * 物理表主键值变更
     */
    PHYSICAL_CHANGE("physical"),
    /**
     * 三要素变更
     */
    PERSON_CHANGE("person"),
    /**
     * 当21、22、25RISKCON表I操作json数据与现有库中不一致时，将当前message对象置为D。
     * 此类型用于标记此操作。
     */
    RISKCON_CHANGE("riskcon"),
    /**
     * 存量重投
     */
    STOCK_AGAIN("stock"),
    /**
     * 重投标志
     */
    AGAIN("again");



    private String value;

    ChangeEnum(String value) {
        this.value = value;
    }

    /**
     * 通过枚举值获取相应枚举类型
     * @param changeEnumValue
     * @return
     */
    // TODO: 2020/8/18 需测试此流处理
    public static ChangeEnum getChangeEnum(String changeEnumValue) {
        return Stream.of(ChangeEnum.values())
                .filter(e -> e.getValue().equals(changeEnumValue))
                .findFirst()
                .orElse(ChangeEnum.NORMAL);
    }

    /**
     * 获取枚举值
     * @return
     */
    public String getValue() {
        return value;
    }
}

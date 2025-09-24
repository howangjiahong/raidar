package com.fulan.dwd.service;

import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.model.SavePhysicalRecordVO;

/**
 * @Author: JiangDexiang
 * @Date: 2020/8/21 15:51
 * @Description:
 * @Version: 1.0
 */
public interface IPhysicalService {
    /**
     * 根据物理表数据的操作类型 执行相应的插入 修改 删除 操作
     * @param physicalRecord 物理表数据
     * @return true-->操作成功
     */
	public SavePhysicalRecordVO savePhysical(PhysicalRecord physicalRecord);
    
    /**
     * 查询在库的数据
     * @param tableName 表名
     * @param rowkey 主键
     * @return
     */
    public PersistPhysicalRecord queryPhysical(String tableName,String rowkey);
    /**
     * 当物理对象的WHERE条件没有满足的时候  如果物理数据在库，则执行一个删除操作
     * 解决由于并发导致的回退数据没有正常删除的补偿
     * false:表示删除失败或者不满足删除条件  true表示删除成功
     * @param whereIsFalse
     * @param indbRecord
     * @return false:表示删除失败或者不满足删除条件  true表示删除成功
     */
    public boolean deletePhysical_whereIsFalse(PhysicalRecord whereIsFalse);
    
    public String getPhysicalOperationType(PhysicalRecord physicalRecord);
}

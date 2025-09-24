package com.fulan.dwd.dao;

import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.hbase.dao.IBaseDao;

public interface IPhysicalDao extends IBaseDao{
	
	 /**
     * 整行保存数据
     * 根据targetScn进行版本比较
     * @param physicalRecord
     * @return
     */
    public boolean insertPhysical_whole(PhysicalRecord physicalRecord);
    /**
	 * 删除物理数据
	 * @param physicalRecord
	 * @return
	 */
	public boolean deletePhysical_whole(PhysicalRecord physicalRecord);
	/**
	 * 整行修改物理表的数据
	 * @param physicalRecord
	 * @return
	 */
	public boolean updatePhysical_whole(PhysicalRecord physicalRecord);
}

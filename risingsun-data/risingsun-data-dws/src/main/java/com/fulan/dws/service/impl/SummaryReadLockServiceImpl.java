package com.fulan.dws.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.dws.dao.SummaryHBaseDaoImpl;
import com.fulan.dws.dao.impl.ISummaryDao;
import com.fulan.dws.model.SummaryDealVO;

/**
 * 汇总层
 * 读锁
 * 设置
 * @author Administrator
 *
 */
public class SummaryReadLockServiceImpl {
	private ISummaryDao summaryDao;
	public SummaryReadLockServiceImpl(){
		summaryDao = new SummaryHBaseDaoImpl();
	}
	/**
	 * 
	 * @param hbaseTableName 需要获取锁的hbase表名
	 * @param rowkey  组件
	 * @param readLockColName 字段
	 * @return
	 * 备注：锁的伸缩频率为1 始终执行加1操作
	 * 如果等于1表示持有 锁
	 * 如果大于1表示未持有锁
	 */
	public long getReadLock(String hbaseTableName,String rowkey,String readLockColName,long amount){
		long readLock=summaryDao.singleIncreament(hbaseTableName, rowkey, Constants.HBASE_TABLES_FAMILY, readLockColName, amount, 3);
		return readLock;
	}
}

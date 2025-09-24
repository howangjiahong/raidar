package com.fulan.hbase.pool;

import com.fulan.hbase.dao.HBaseConnection;

public interface HBaseConnectionPool {

	/**
	 * 获取一个连接
	 * @return
	 */
	public HBaseConnection getConnection();

	/**
	 * 归还一个连接
	 */
	public void returnConnection(HBaseConnection connection);

}

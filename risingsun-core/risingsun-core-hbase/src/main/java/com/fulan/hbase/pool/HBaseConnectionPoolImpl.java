package com.fulan.hbase.pool;

import org.apache.commons.pool2.impl.GenericObjectPool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fulan.hbase.dao.HBaseConnection;

public class HBaseConnectionPoolImpl implements HBaseConnectionPool {

	Logger logger = LoggerFactory.getLogger(getClass());
	GenericObjectPool<HBaseConnection> pool;

	@Override
	public HBaseConnection getConnection() {
		HBaseConnection borrowObject = null;
		try {
			borrowObject = pool.borrowObject();
		} catch (Exception e) {
			throw new RuntimeException("从连接池中获取连接出错！,获取超时", e);
		}
		return borrowObject;
	}

	@Override
	public void returnConnection(HBaseConnection connection) {
		pool.returnObject(connection);
	}

	public GenericObjectPool<HBaseConnection> getPool() {
		return pool;
	}

	void setPool(GenericObjectPool<HBaseConnection> pool) {
		this.pool = pool;
	}

}

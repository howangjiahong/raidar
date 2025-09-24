package com.fulan.hbase.pool;

import java.io.IOException;
import org.apache.commons.pool2.PooledObject;
import org.apache.commons.pool2.PooledObjectFactory;
import org.apache.commons.pool2.impl.DefaultPooledObject;
import org.apache.hadoop.hbase.HTableDescriptor;
import org.apache.hadoop.hbase.client.Admin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.hbase.util.ConnectionUtil;
import com.fulan.hbase.dao.HBaseConnection;

public class ConnectionFactory implements PooledObjectFactory<HBaseConnection> {

	Logger logger = LoggerFactory.getLogger(getClass());

	/**
	 * 创建新连接
	 */
	@Override
	public PooledObject<HBaseConnection> makeObject() throws Exception {
		HBaseConnection connection = ConnectionUtil.getConnection();
		DefaultPooledObject<HBaseConnection> defaultPooledObject = new DefaultPooledObject<HBaseConnection>(connection);
		PrintLogUtil.println("------------------------------------------------------");
		return defaultPooledObject;
	}

	/**
	 * 销毁连接
	 */
	@Override
	public void destroyObject(PooledObject<HBaseConnection> p) throws Exception {
//		 HBaseConnection object = p.getObject();
//		 try {
//		 object.destory();
//		 } catch (Exception e) {
//		 logger.error("destroyObject 关闭hbase连接出错！", e);
//		 throw new RuntimeException(e);
//		 }

	}

	/**
	 * 心跳，保持连接活性，防止超时死掉<br>
	 * 验证连接是否可用
	 */
	@Override
	public boolean validateObject(PooledObject<HBaseConnection> p) {
		boolean res = p.getObject() instanceof HBaseConnection;

		HBaseConnection object = p.getObject();
		if (object.isClosed()) {
			throw new RuntimeException("hbase connection 已关闭");
		}
		Admin admin;
		try {
			admin = object.getAdmin();
			HTableDescriptor[] listTables = admin.listTables();
			logger.debug("validateObject -> " + listTables.toString());
		} catch (IOException e) {
			logger.error("验证hbase连接是否可用时出错！", e);
			return false;
		}
		return res;
	}

	/**
	 * 获取到连接后，初始化连接
	 */
	@Override
	public void activateObject(PooledObject<HBaseConnection> p) throws Exception {
		// HBaseConnection object = p.getObject();
		// if (object.isClosed()) {
		// throw new RuntimeException("hbase connection 已关闭");
		// }
		// Admin admin = object.getAdmin();
		// HTableDescriptor[] listTables = admin.listTables();
		// logger.debug("connect activateObject -> " + listTables);
	}

	/**
	 * 归还连接时操作
	 */
	@Override
	public void passivateObject(PooledObject<HBaseConnection> p) throws Exception {
		logger.debug(" hbase connectionfactory passivateObject ");
	}

}

package com.fulan.hbase.pool;

import org.apache.commons.pool2.impl.AbandonedConfig;
import org.apache.commons.pool2.impl.GenericObjectPool;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.fulan.hbase.dao.HBaseConnection;

public class PoolInitialization  {
	Logger logger = LoggerFactory.getLogger(getClass());
	private static final Integer POOL_SIZE = 1;
	// 获取连接时的超时时间
	private final static long GET_CONNECTION_TIMEOUT_MILL = 3 * 1000; // 3秒超时

	public HBaseConnectionPool genPool() {
		HBaseConnectionPoolImpl pool = new HBaseConnectionPoolImpl();
		ConnectionFactory genConnectionFactory = genConnectionFactory();
		GenericObjectPoolConfig config = genPoolConfig();
		if (config.getMaxTotal() < 1) {// 没有开启hbase
			return null;
		}
		GenericObjectPool<HBaseConnection> personPool = new GenericObjectPool<>(genConnectionFactory, config);
		pool.setPool(personPool);
		AbandonedConfig abandonedConfig = new AbandonedConfig();
		abandonedConfig.setRemoveAbandonedOnMaintenance(true); // 在Maintenance的时候检查是否有泄漏
		abandonedConfig.setRemoveAbandonedOnBorrow(true); // borrow 的时候检查泄漏
		abandonedConfig.setRemoveAbandonedTimeout(10); // 如果一个对象borrow之后10秒还没有返还给pool，认为是泄漏的对象
		personPool.setAbandonedConfig(abandonedConfig);
		try {
			personPool.preparePool();
		} catch (Exception e) {
			logger.error("初始化hbase连接池出错！", e);
		}
		return pool;
	}

	public ConnectionFactory genConnectionFactory() {
		ConnectionFactory factory = new ConnectionFactory();
		return factory;
	}

	public GenericObjectPoolConfig genPoolConfig() {
		GenericObjectPoolConfig config = new GenericObjectPoolConfig();
		config.setTestOnBorrow(false);
		config.setTestOnReturn(false);
		config.setTestWhileIdle(true);
		config.setMinEvictableIdleTimeMillis(10 * 60 * 1000L); // 心跳测试，10分钟一次
		config.setMaxWaitMillis(GET_CONNECTION_TIMEOUT_MILL); // 获取连接 3秒超时
		config.setMaxIdle(POOL_SIZE);
		config.setMinIdle(POOL_SIZE);
		config.setMaxTotal(POOL_SIZE);
		return config;
	}
}

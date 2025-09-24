package com.fulan.hbase.dao;

import java.io.IOException;
import java.util.concurrent.ExecutorService;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.*;
import com.fulan.hbase.pool.ConnectionGet;

/***
 * @Author Yunxuan.Fan
 * @Description //
 * @Date 17:48 2020/8/17
 * @Param
 * @return
 **/
public class HBaseConnection implements Connection {

	private Connection connection;

	public HBaseConnection(Connection connection) {
		if (null == connection) {
			throw new RuntimeException("connection 为空！");
		}
		this.connection = connection;
	}

	@Override
	public void abort(String arg0, Throwable arg1) {
		connection.abort(arg0, arg1);
	}

	@Override
	public boolean isAborted() {
		return connection.isAborted();
	}

	@Override
	public void close() throws IOException {
		ConnectionGet.returnHbaseConnection(this);
	}

	@Override
	public Admin getAdmin() throws IOException {
		return connection.getAdmin();
	}

	@Override
	public BufferedMutator getBufferedMutator(TableName arg0) throws IOException {
		return connection.getBufferedMutator(arg0);
	}

	@Override
	public BufferedMutator getBufferedMutator(BufferedMutatorParams arg0) throws IOException {
		return connection.getBufferedMutator(arg0);
	}

	@Override
	public Configuration getConfiguration() {
		return connection.getConfiguration();
	}

	@Override
	public RegionLocator getRegionLocator(TableName arg0) throws IOException {
		return connection.getRegionLocator(arg0);
	}

	@Override
	public Table getTable(TableName arg0) throws IOException {
		return connection.getTable(arg0);
	}

	@Override
	public Table getTable(TableName arg0, ExecutorService arg1) throws IOException {
		return connection.getTable(arg0, arg1);
	}

	@Override
	public boolean isClosed() {
		return connection.isClosed();
	}

	@Override
	public TableBuilder getTableBuilder(TableName tableName, ExecutorService executorService) {
		return connection.getTableBuilder(tableName,executorService);
	}

}

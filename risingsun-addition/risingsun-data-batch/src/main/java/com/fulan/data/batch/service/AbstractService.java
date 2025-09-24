package com.fulan.data.batch.service;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringHelper;
import com.fulan.core.base.util.StringUtil;
import com.fulan.data.batch.model.SQLEntity;
import com.fulan.data.batch.util.XmlDigester;
import com.fulan.hbase.auth.ClusterAuthentication;
import com.fulan.hbase.constants.HbaseSystemConfig;
import com.fulan.hbase.dao.HbaseOperation;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.apache.spark.sql.SQLContext;
import org.apache.spark.sql.SparkSession;
import org.datanucleus.util.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.Tuple2;
import java.io.BufferedReader;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Serializable;
import java.io.UnsupportedEncodingException;
import java.net.URISyntaxException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * @Author: JiangDexiang
 * @Date: 2020/9/19 11:14
 * @Description: 批量程序基类
 * @Version: 1.0
 */
public abstract class AbstractService implements Serializable {
    protected Logger logger = LoggerFactory.getLogger(AbstractService.class);
    protected Properties properties;
    private String env ;
    private String appName;
    protected transient Map<String, List<SQLEntity>> sqlMap;
    protected transient SparkSession session;
    protected transient SparkContext sc;
    protected transient SQLContext sqlContext;
    protected transient List<SQLEntity> sqlList;
    protected IBaseDao baseDao=new BaseHBaseDaoImpl();
    /**
     * 流程方法
     *
     * @param properties 参数
     */
    public final void process(Properties properties) {
        if (properties == null || properties.isEmpty()) {
            throw new NullPointerException("properties is not set.");
        }
        this.properties = properties;
        this.appName = properties.getProperty(Constants.APP_NAME);
        this.env = properties.getProperty(Constants.ENV);
        System.setProperty(Constants.ENV,this.env);
        doAuth();
        initContext();
        loadSql();
        this.before();
        this.service(sqlList);
        this.after();
        this.colseConnection();
    }

    /**
     * 加载XML文件
     */
    private void loadSql() {
        String path = properties.getProperty(Constants.ROOT_PATH);
        // 当AppConstant.FILES没有赋值时，表时读取path目录下所有文件
        String filename = properties.getProperty(Constants.FILES, "all");
        String execFileName = properties.getProperty(Constants.FILES);
        String master = properties.getProperty("master");
        if("cluster".equals(master)){
            String xml = readXMLFile(filename);
            sqlList =  XmlDigester.xmlToBeans(xml);
        }else{
            sqlMap = XmlDigester.xmlToBeansWithMapByExternalFile(path, filename);
            if (StringHelper.isNotBlank(execFileName)) {
                sqlList = sqlMap.get(execFileName);
            }
        }
    }

    /**
     * 认证
     */
    private void doAuth() {
        try {
            String username = HbaseSystemConfig.getInstance().getUserPrincipal();
            if(Constants.ENVLOCALNAME.equals(this.env)){
                ClusterAuthentication.authLocal(username);
                PrintLogUtil.println("--------------------local auth !!!!!------userPrincipal:"+username);
            }else{
//                ClusterAuthentication.auth();
                PrintLogUtil.println("---------------------------cluster Auth !!!!!");
            }
            PrintLogUtil.println("---------------------------Cluster Auth success!!!!!------userPrincipal:"+username);
        } catch (IOException e) {
            logger.error(e.getMessage(), e);
        } catch (URISyntaxException e) {
            logger.error(e.getMessage(), e);
        }
    }

    /**
     * 初始化SparkContext和HiveContext
     */
    private void initContext() {
        SparkConf conf = new SparkConf();
        conf.set("spark.hbase.obtainToken.enabled",  "true");
        conf.set("spark.inputFormat.cache.enabled", "false");
        conf.set("spark.driver.maxResultSize", "6g");

        if(StringUtils.isEmpty(appName)){
            appName = "ZHLP_" + properties.getProperty(Constants.SERVICE_NAME);
        }
        session = SparkSession
                .builder()
                .appName(appName)
                .config(conf)
                .getOrCreate();

        sc = session.sparkContext();
        sc.setLogLevel("ERROR");
        sqlContext = session.sqlContext();
    }

    protected abstract void before();

    protected abstract void service(List<SQLEntity> sqlList);

    protected abstract void after();

    public void colseConnection(){
        if(session != null){
            session.stop();
            PrintLogUtil.printLog("----------------!!!!! session is stoped !!!!!---------------------");
        }
    }
    
    /**
	 * 标准SCN号生成的规则
	 * 优先级字段+SCN+SEQID
	 * 如果优先级字段为空设置数据为A01
	 */
	public Tuple2<String, String> createScn_general(String oriScn,String oriSeqid,String oriPriority){
		if(StringUtil.isEmpty(oriPriority)){
			oriPriority="A00";
		}
		String scn_temp = StringUtil.maskNumString(oriScn, 15);
		String seqId_temp = StringUtil.maskNumString(oriSeqid, 10);
		String scn = oriPriority+scn_temp+seqId_temp;
		return new Tuple2<String, String>(oriPriority, scn);
	}

    private  String readXMLFile(String filename){
        StringBuffer sbf = new StringBuffer("");
        try {
            filename = "./"+filename;
            FileInputStream fis = new FileInputStream(filename);
            //最后的"GBK"根据文件属性而定，如果不行，改成"UTF-8"试试
            InputStreamReader reader = new InputStreamReader(fis,"GBK");
            BufferedReader br = new BufferedReader(reader);
            String line;
            while ((line = br.readLine()) != null) {
                sbf.append(line).append("\n");
            }
            br.close();
            reader.close();
        } catch (FileNotFoundException e) {
            e.printStackTrace();
        } catch (UnsupportedEncodingException e) {
            e.printStackTrace();
        } catch (IOException e) {
            e.printStackTrace();
        }
        return sbf.toString();
    }
}

package com.fulan.ads.test.zhb.dws;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.exception.BusinessException;
import com.fulan.core.base.util.ResourceUtil;
import com.fulan.hbase.constants.HbaseEnvConstant;
import com.fulan.hbase.dao.HBaseConnection;
import com.fulan.hbase.dao.HbaseOperation;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.TableNotFoundException;
import org.apache.hadoop.hbase.client.*;
import org.apache.hadoop.hbase.security.AccessDeniedException;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.util.*;

import static com.fulan.hbase.dao.HbaseOperation.getconnection;

public class 定损滞留测试 {
    private static final long serialVersionUID = 1L;
    private static final Logger logger = LoggerFactory.getLogger(HbaseOperation.class);
    private static volatile HBaseConnection conn;
    private static final int NUMBER_OF_RETRIES = 3; //保存hbase失败时,如果保存次数小于该值,重新保存,否则抛出异常
    private static final String COMMON_DAO_1016 = "COMMON-DAO-1016"; //访问hbase权限不足异常的异常类型
    private static final String COMMON_1001 = "COMMON-1001"; //hbase表不存在异常的异常类型
    private static final String COMMON_DAO_1003 = "COMMON-DAO-1003"; //保存失败异常的异常类型
    private static final String COMMON_1000 = "COMMON-DAO-1000"; //保存未知失败异常的异常类型
    static {
        System.setProperty("env","pro_test");
    }
    @Test
    public void update(){
        Properties systemConfig = new Properties();
        String configName = "hbase-config.properties";
        //String path = "config/hdpConf/local/hbase-config.properties";
        InputStream is = null;
        try {
            String env = System.getProperty("env", Constants.ENVPRONAME);
            String path = "";
            System.out.println(Constants.ENVLOCALNAME);
            System.out.println(Constants.ENVDEVNAME);
            System.out.println(Constants.ENVPRONAME);
            if (Constants.ENVLOCALNAME.equals(env)) {
                path = "config/hdpConf/" + env + "/"+configName;
            } else if (Constants.ENVDEVNAME.equals(env) || Constants.ENVPRONAME.equals(env)) {
                path =  "config/" +configName;
            }
            System.out.println(path);
            systemConfig = ResourceUtil.loadPropertiesConfig(systemConfig, configName
                    , path);new Properties();
            System.out.println(Arrays.toString(systemConfig.keySet().toArray()));
        } catch (Exception e) {


        } finally {
            if (is != null) {
                try {
                    is.close();
                } catch (IOException e) {

                }
            }
        }
    }


    @Test
    public void delete() {

        //long l = HbaseOperation.singleIncreament("cb_zyy_zhlp:claim_dws_rploss_delay_carnum".toUpperCase(Locale.ROOT), "70ceaa|53013100", "pi", "task_num", 30000L, 3);
        //System.out.println(l);

        List<Result> results = scanDate_Limit_10(Constants.DWS_PARTION + "CLAIM_DWS_RPLOSS_DELAY_CARNUM");
        for (Result s :results){
            String s1 = new String(s.getRow());
            System.out.println(s + "                    "+s1);

        }
        /*for (String s : dws.keySet() ) {
            System.out.println(s + "\t"+ dws.get(s));
        }
        System.out.println(dws.get("comcode"));
        */
    }
      @Test
    public void test() throws FileNotFoundException {

          String HBASE_SITE_XML =  "/config/hdpConf/" + System.getProperty(HbaseEnvConstant.ENV_KEY,Constants.ENVPRONAME)
                  + "/hbase-site.xml";
          System.out.println(HBASE_SITE_XML);
          InputStream configPathAsStream = ResourceUtil.getConfigPathAsStream(HBASE_SITE_XML);
          Configuration entries = new Configuration();
          entries.addResource(configPathAsStream);
          Iterator<Map.Entry<String, String>> iterator = entries.iterator();
          while (iterator.hasNext()){
              Map.Entry<String, String> next = iterator.next();
              System.out.println(next.getKey() +"------>"+ next.getValue());
          }
    }




    public static List<Result> scanDate_Limit_10(String tableName){
        Connection connection = null;
        Table table = null;
        ResultScanner rScanner = null;
        List<Result> resultList = new ArrayList<Result>();
        try{
            connection = getconnection();
            table = connection.getTable(TableName.valueOf(tableName));
            Scan scan = new Scan();
            scan.setStartRow(("000000|").getBytes());
            scan.setStopRow(("fffff8|").getBytes());
            scan.setCaching(1000);
            //scan.setLimit(10);
            rScanner = table.getScanner(scan);
            int i = 0;
            for (Result r = rScanner.next(); r != null; r = rScanner.next()) {
                resultList.add(r);
            }
        }
        catch(AccessDeniedException ex)
        {
            throw new BusinessException(COMMON_DAO_1016, new String[]{tableName,"",BusinessException.getErrorMessage(ex)},ex);
        }
        catch (TableNotFoundException e)
        {
            throw new BusinessException(COMMON_1001, new String[]{tableName,BusinessException.getErrorMessage(e)},e);
            //表找不到异常不用重试,直接返回这批失败
        }
        catch (Exception e)
        {
            e.printStackTrace();
        }
        finally {
            if (rScanner != null) {
                // Close the scanner object.
                rScanner.close();
            }
            if (table != null) {
                try {
                    // Close the HTable object.
                    table.close();
//					connection.close();
                } catch (IOException e) {
                    logger.error("Close table failed ", e);
                }
            }
        }

        return resultList;
    }



}

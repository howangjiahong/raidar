package com.fulan.data.batch.model;

import java.util.Properties;
import java.util.Set;

/**
 * @Author: JiangDexiang
 * @Date: 2020/9/19 20:45
 * @Description:
 * @Version: 1.0
 */
public class SQLEntity extends BaseEntity implements Comparable<SQLEntity> {
/**
 *
 */
private static final long serialVersionUID = -5988502162567986019L;
private String sql;
private String stage;
private int order;
private String type;
private Properties params;

public SQLEntity() {
        }

public SQLEntity(String sql, String stage, String type, int order, Properties params) {
        this.sql = sql;
        this.stage = stage;
        this.type = type;
        this.order = order;
        this.params = params;
        //this.sql=getSql();
        }

public String getType() {
        return type;
        }

public void setType(String type) {
        this.type = type;
        }

public String getSql() {
        return dealSql();
        }

public void setSql(String sql) {
        this.sql = sql;
        }

public String getStage() {
        return stage;
        }

public void setStage(String stage) {
        this.stage = stage;
        }

public int getOrder() {
        return order;
        }

public void setOrder(int order) {
        this.order = order;
        }

public Properties getParams() {
        return params;
        }

public void setParams(Properties params) {
        this.params = params;
        }

@Override
public int compareTo(SQLEntity entity) {
        if (entity == null) {
            return 1;
        }
        return this.getOrder() - entity.getOrder();
        }

public String dealSql(){
        if(this.params==null||this.params.isEmpty()){
        return this.sql;
        }
        if(this.sql==null){
        return "";
        }
        Set<Object> paramSet=this.params.keySet();
        String sqlstr=this.sql;
        for(Object pkey:paramSet){
        String pname=(String) pkey;
        String value=this.params.getProperty(pname);
        sqlstr=sqlstr.replaceAll("\\{"+pname+"\\}", "'"+value+"'");
        }
        return sqlstr;
        }

}

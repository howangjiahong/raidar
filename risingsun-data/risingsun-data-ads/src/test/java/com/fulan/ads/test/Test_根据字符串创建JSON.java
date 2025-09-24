package com.fulan.ads.test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.Test;

import com.alibaba.fastjson.JSONObject;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.ods.unitTest.OdsTestBase;

public class Test_根据字符串创建JSON extends OdsTestBase{
	@Test
	public void test_根据字符串创建Json(){
		String tableName="";
		String heads="| accidentno             | damagecode | damagename  | damagecatalogcode | damagecatalogname                        | damagetypecode | damagetypename | damagecausationcode | damagecausationname | checktype | checkercode | checkername | checksite                        | checkareaprovince | checkareacity | checkareadistrict | damageareaprovince | damageareacity | damageareadistrict | checkdate           | arrivelocaletime    | checkway | woundflag | replevyflag | handleunit | optiontype | damagetype | eyewitness | accidentchecktype | specialcare | lossitemtype | cardamagestatus | remotesites | firepoint | secondstartup | carflooded | waterheight | overrun | overruntype | refit | inputtime           | inserttimeforhis    | operatetimeforhis   | selfusenature | checkreason | checktasktype | reassignflag | dml_type | datainserttime      | commit_timestamp    | faultbehaviorcode | faultbehaviorname | checkareaprovincename | checkareacityname | checkareadistrictname | accidentcertclassify | orig_etl_jobdate | orig_etl_systime    |";
		String values="| G201505010000000000092 | 456_C      | 碰撞-车与车 | 100               | 交通事故类                               | 199            | 其它交通事故   | 009                 | 疏忽大意、措施不当  | NULL      | 8000172087  | 周新星      | 京沪高速苏州新区出口             | 320000            | 320500        | 320501            | 320000             | 320500         | 320501             | 2015-05-01 00:00:00 | 2015-05-01 18:33:22 | 003      | 0         | NULL        | 01         | 1          | NULL       | 0          | 10                | NULL        | NULL         | NULL            | NULL        | NULL      | NULL          | NULL       | NULL        | NULL    | NULL        | NULL  | 2015-05-01 00:00:00 | 2015-05-01 08:34:16 | 2015-05-01 18:38:45 | NULL          | NULL        | NULL          | NULL         | I        | 2018-11-12 23:59:57 | 2018-11-12 23:59:57 | NULL              | NULL              | NULL                  | NULL              | NULL                  | NULL                 | 20200719         | 2020-07-20 21:28:56 |";
		this.createJson(tableName, heads, values);
	}
	@Test
	public void test_clmbusi_prplregist_案件基本信息(){
		String tableName="clmbusi_prplregist";
		String heads="| registno               | policyno               | insuredmobile | classcode | riskcode | policytype | insuredcode      | insuredname              | licenseno | lflag | casetype | claimtype | indemnityduty | indemnitydutyrate | acceptflag | comcode  | comcname               | comflag | claimcomcode | claimcomcname | commiflag | otherplaceflag | replacerepayflag | disreplacerepayflag | involvewound | deathdisability | propflag | ismajorcase | reportflag | fraudriskflag | disputeflag | customno    | customlevel | mercyflag | casesubtype | caseexcesstype | casetp | isambulance | escapeflag | replevyflag | replevyreason | thirdcomflag | riskclass | injureexteriorcode | injureexteriorname | claimflag | drunkendriving | istrailer | reportdate          | reporthour | reportorname | reporttype | reportorphoneno | reportormobile | reportoraddress | linkername | linkerphoneno | linkermobile | linkerpostcode | linkeraddress | siteflag | sceneregistfalg | ispolice | policedate | repairreport | caraddress | registnature | reportdriver | isselfregist | selfcheck | canceldate | cancelperson | cancellinkerno | cancelphoneno | cancelconnection | cancelreason | cancelexplanation | allverifytime       | simplecasesflag | autocompensate | remindersno | complaintsno | suspiciouscall | cifastpayment | paytype | iscontainb | perilcount | claimindemnityduty | claimindemnitydutyrate | enddate             | startdate           | originenddate       | originstartdate     | inputtime           | inserttimeforhis    | operatetimeforhis   | cangetrepairfactory | carprovince | carcity | cardistrict | caseregistno | dutytime | dutyopinion | driverno | casepolicyno | insuredaccountid | claimeraccountid | confirmtype | caseworkway | isdlsubrogation | isallsmallamountinjury | claimerauth | isbindingalipay | isinsured | insureidno | insurephone | offlinepolicy | isonlinecase | customerphoneno | classifycase | classifycasename | esticaseenddate | isautoschedulesuccess | vitalperson | relationpolicyno | policysource1 | policysource2 | dml_type | datainserttime      | commit_timestamp    | originalpolicyno | originalpolicynobi | bindingstatus | bihandlercode | cihandlercode | totalquality | allverifytimew | newprocaseflag | allverifytimec | sumclaimflag | selfapplypay | amlrisklevel | isnoscene | isseriouscase | checkercode | orig_etl_jobdate | orig_etl_systime    |";
		String values="| RDDH320150000003269437 | PDDH201531010509000174 | NULL          | D         | DDH      | 2          | 3101050000002391 | 上海立信会计帐册纸品公司 | 沪H90060  | NULL  | 2        | NULL      | 0             | 100               | Y          | 31010502 | 虹口支公司综合业务一部 | J       | 31010000     | 上海分公司    | 0         | 1              | 0                | 0                   | 0            | NULL            | 0        | NULL        | NULL       | NULL          | NULL        | 90014404738 | NULL        | 0         | 0           | 0              | 1      | 0           | NULL       | NULL        | NULL          | NULL         | NULL      | NULL               | NULL               | NULL      | NULL           | NULL      | 2015-05-01 00:00:00 | 08:14:32   | 江兴良       | 01         | 13701787784     | NULL           | NULL            | 江兴良     | NULL          | 13701787784  | NULL           | NULL          | 1        | 1               | 0        | NULL       | 0            | NULL       | NULL         | 江兴良       | 0            | NULL      | NULL       | NULL         | NULL           | NULL          | NULL             | NULL         | NULL              | 2015-05-18 17:30:08 | 0               | NULL           | NULL        | NULL         | 0              | NULL          | NULL    | 1          | 0          | 0                  | 100                    | 2016-02-17 00:00:00 | 2015-02-17 00:00:00 | 2016-02-17 00:00:00 | 2015-02-17 00:00:00 | 2015-05-01 00:00:00 | 2015-05-01 08:16:57 | 2015-05-27 15:53:09 | NULL                | NULL        | NULL    | NULL        | NULL         | NULL     | NULL        | NULL     | NULL         | NULL             | NULL             | NULL        | NULL        | NULL            | NULL                   | NULL        | NULL            | NULL      | NULL       | NULL        | NULL          | NULL         | NULL            | NULL         | NULL             | NULL            | NULL                  | NULL        | NULL             | NULL          | NULL          | I        | 2018-11-13 00:19:41 | 2018-11-13 00:19:41 | NULL             | NULL               | NULL          | NULL          | NULL          | NULL         | NULL           | NULL           | NULL           | NULL         | NULL         | NULL         | NULL      | NULL          | NULL        | 20200722         | 2020-07-23 11:44:22 |";
		this.createJson(tableName, heads, values);
	}
	@Test
	public void test_clmbusi_prplaccidentcaserelated_事故案件关联表(){
		String tableName="clmbusi_prplaccidentcaserelated";
		String heads=""+
				"| registno               | accidentno             | policyno               | claimno | classcode | riskcode | comcode  | comname                | applicode        | appliname                | insuredcode      | insuredname              | projectserialno | projectname | repairchannelcode | itemid             | licenseno | engineno | vinno             | frameno           | customno    | customlevel | casetp | casetype | linkpolicyno | accidenttype | originalflag | validstatus | flag | actuallicenseno | inputtime           | inserttimeforhis    | operatetimeforhis   | dml_type | datainserttime      | commit_timestamp    | orig_etl_jobdate | orig_etl_systime    |"
				+ "";
		
		String values=""+
				"| RDDH320150000003269437 | G201505010000000000092 | PDDH201531010509000174 | NULL    | D         | DDH      | 31010502 | 虹口支公司综合业务一部 | 3101050000002391 | 上海立信会计帐册纸品公司 | 3101050000002391 | 上海立信会计帐册纸品公司 | NULL            | NULL        | NULL              | CDDH20150000000161 | 沪H90060  | 306891   | LSVTN13378N695955 | LSVTN13378N695955 | 90014404738 | NULL        | 1      | 2        | NULL         | 0000000000   | 1            | 1           | NULL | NULL            | 2015-05-01 00:00:00 | 2015-05-01 08:16:57 | 2015-05-01 08:16:57 | I        | 2018-11-12 23:39:37 | 2018-11-12 23:39:37 | 20200719         | 2020-07-20 17:34:27 |"
				+ "";
		this.createJson(tableName, heads, values);
	}
	@Test
	public void test_clmbusi_prplaccidentcheck_事故查勘基本信息表(){
		String tableName="clmbusi_prplaccidentcheck";
		String heads=""+
				"| accidentno             | damagecode | damagename  | damagecatalogcode | damagecatalogname                        | damagetypecode | damagetypename | damagecausationcode | damagecausationname | checktype | checkercode | checkername | checksite                        | checkareaprovince | checkareacity | checkareadistrict | damageareaprovince | damageareacity | damageareadistrict | checkdate           | arrivelocaletime    | checkway | woundflag | replevyflag | handleunit | optiontype | damagetype | eyewitness | accidentchecktype | specialcare | lossitemtype | cardamagestatus | remotesites | firepoint | secondstartup | carflooded | waterheight | overrun | overruntype | refit | inputtime           | inserttimeforhis    | operatetimeforhis   | selfusenature | checkreason | checktasktype | reassignflag | dml_type | datainserttime      | commit_timestamp    | faultbehaviorcode | faultbehaviorname | checkareaprovincename | checkareacityname | checkareadistrictname | accidentcertclassify | orig_etl_jobdate | orig_etl_systime    |"
				+ "";
		
		String values=""+
				"| G201505010000000000092 | 456_C      | 碰撞-车与车 | 100               | 交通事故类                               | 199            | 其它交通事故   | 009                 | 疏忽大意、措施不当  | NULL      | 8000172087  | 周新星      | 京沪高速苏州新区出口             | 320000            | 320500        | 320501            | 320000             | 320500         | 320501             | 2015-05-01 00:00:00 | 2015-05-01 18:33:22 | 003      | 0         | NULL        | 01         | 1          | NULL       | 0          | 10                | NULL        | NULL         | NULL            | NULL        | NULL      | NULL          | NULL       | NULL        | NULL    | NULL        | NULL  | 2015-05-01 00:00:00 | 2015-05-01 08:34:16 | 2015-05-01 18:38:45 | NULL          | NULL        | NULL          | NULL         | I        | 2018-11-12 23:59:57 | 2018-11-12 23:59:57 | NULL              | NULL              | NULL                  | NULL              | NULL                  | NULL                 | 20200719         | 2020-07-20 21:28:56 |"
				+ "";
		this.createJson(tableName, heads, values);
	}
	//CLMBUSI_待查勘案件数_员工代码表_prpduser_V01
	@Test
	public void test_clmbusi_prpduser_员工代码表(){
		String tableName="clmbusi_prpduser";
		String heads=""+
				"| usercode   | mobile      | address | postalcode | email                    | usertype | codeflag | loginsystem | newusercode | validstatus | oldpassword | defeatlogtimes | locktime | vocationcode | createdate          | partintime          | positioncode | positionname | titlecode | titlename | titlelevel | totalintegral | currentyearintegral | expertfieldcode | workphone   | positioncertificateno | positionstatus | contractype | firstlogin | professionalno | flag | assesscompanycode | evaluationgrade | goodkind | expertback | servicearea | assessorcertificateno | postcode | postname | rankcode | rankname | position1 | authenticrank | jobrank | positionno | workyear | companyyear | checkyear | outpositiontime | inserttimeforhis    | operatetimeforhis   | signstatus | isnationwide | validdate | dml_type | datainserttime      | commit_timestamp    | username | userename | password                         | seal | passwordsetdate | passwordexpiredate | oldusercode | comcode  | makecom  | identifytype | identifynumber     | sex  | age  | birthday | nationality | countrycode | marriage | accountcode | phone         | faxnumber | orig_etl_jobdate | orig_etl_systime    |"
				+ "";
		
		String values=""+
				"| 8000137429 | 15055179779 | NULL    | 230000     | zhuleiah@ccic-net.com.cn | 1        | NULL     | NULL        | 8000137429  | 0           | NULL        | NULL           | NULL     | NULL         | 2019-06-12 00:00:00 | 2011-01-14 00:00:00 | NULL         | NULL         | NULL      | NULL      | 1          | NULL          | NULL                | NULL            | 15055179779 | NULL                  | 1              | NULL        | NULL       | NULL           | NULL | NULL              | NULL            | NULL     | NULL       | NULL        | NULL                  | 230000   | NULL     | NULL     | NULL     | NULL      | 1             | NULL    | NULL       | NULL     | NULL        | NULL      | NULL            | 2015-04-30 21:14:09 | 2019-06-13 02:00:15 | 4          | NULL         | NULL      | U        | 2019-06-13 02:00:23 | 2019-06-13 02:00:15 | 朱磊     | ZhouLei   | 387353D6C9968EE88A88731200AB3BDC | NULL | NULL            | NULL               | NULL        | 34010101 | 34010101 | 01           | 342425198511250032 | NULL | NULL | NULL     | NULL        | NULL        | NULL     | NULL        | 0551-65420731 | NULL      | 20200901         | 2020-09-02 19:16:12 |"
				+ "";
		this.createJson(tableName, heads, values);
	}
	@Test
	public void test_clmbusi_prpduser_机构代码表(){
		String tableName="EDW_PRM_COMPANY_ORGAN";
		String heads=""+
				"| comcode  | comcname                   | comename | comcode1 | comname1 | comcode2 | comname2   | comcode3 | comname3       | comcode4 | comname4                   | comtype  | comlevel | uppercomcode | taxnumber | phonenumber   | addresscname                            | addressename | postcode | validstatus | centerflag | insurername                                | dwarticle | articlecode | faxnumber | comattribute | manager | accountleader | cashier | accountant | remark | newcomcode | acntunit | acccode | outerpaycode | innerpaycode | flag | licenseno       | circcomcode  | begindate  | licenceendate | areacode | xgbranchflag | deptlevel | sourcesystem | edw_i_changedate | edw_u_changedate | edw_etl_systime                 | comcode5 | comname5                   | comcode6 | comname6                   |"
				+ "";
		
		String values=""+
				"| 34010101 | 合肥中心支公司车商渠道条线 |          | 34000000 | 安徽     | 34010000 | 安徽分公司 | 34010100 | 合肥中心支公司 | 34010101 | 合肥中心支公司车商渠道条线 | 11111022 | 6        | 34010100     |           | 0551-65420701 | 合肥市政务区南二环路959号财智中心A座7楼 |              | 230041   | 1           | 3          | 中国大地财产保险股份有限公司合肥中心支公司 |           | BM0101      |           |              |         |               |         |            |        | 34010101   |          |         | 34010000     | 34010000     | 0N1  | 000010340100800 | 000010340101 | 2011-01-31 | 9999-01-01    |          |              | 1         | 05           | 20200825         | 20200825         | 26-8月 -20 01.42.24.000000 上午 | 34010101 | 合肥中心支公司车商渠道条线 | 34010101 | 合肥中心支公司车商渠道条线 |"
				+ "";
		this.createJson(tableName, heads, values);
	}
	//clmbusi_t_edf_task
	@Test
	public void test_clmbusi_t_edf_task_事故任务表(){
		String tableName="clmbusi_t_edf_task";
		String heads=""+
				"| taskid    | processid | processcreatetime   | parentid  | prevtaskid | taskcatalog | tasktype | taskcode | nodetype        | taskstatus | inbox      | queuename | owner      | createtime          | assigntime          | starttime           | endtime             | operatetime         | duedate             | priority | startback | back | autoend | lockowner | locktime | suspendtime | taskaction | signcompletenum | signresult | signresulttype | completeaction | timeout | timeoutaction | exectime            | repeatcount | duration | reassignflag | acceptflag | accidentno             | accidenttype | authlevel | businessmainkey        | businesskey            | businessstatus | cancel | casetype | claimcom | comcode  | damageendtime       | damagestarttime     | ismajorcase | enduser    | optiontype | policyno               | registno               | remark | remarktime | reportdate | taskcaritems      | taskpersonitems | taskpropitems | isanypay | insuredname                      | project                | customerno | customertype | customerlevel | licenseno | riskcode | classcode | anypayflag | trackid                          | overpower | vfield1           | vfield2      | vfield3 | vfield4 | vfield5 | vfield6 | vfield7 | vfield8 | vfield9 | vfield10 | vfield11 | vfield12 | vfield13 | vfield14 | vfield15 | vfield16 | vfield17 | vfield18                             | vfield19 | vfield20 | vfield21 | vfield22 | vfield23 | vfield24 | vfield25 | vfield26 | vfield27 | vfield28 | vfield29 | vfield30 | vfield31 | vfield32 | vfield33 | vfield34 | vfield35 | vfield36 | vfield37 | vfield38 | vfield39 | vfield40 | dfield1 | dfield2 | dfield3 | dfield4 | dfield5 | dfield6 | dfield7 | dfield8 | dfield9 | dfield10 | nfield1 | nfield2 | nfield3 | nfield4 | nfield5 | nfield6 | nfield7 | nfield8 | nfield9 | nfield10 | nfield11 | nfield12 | nfield13 | nfield14 | nfield15 | sign | isphonestraight | personbatchremind | vitalperson | reporttype | applyclaim | emergency | relationpolicyno | dml_type | datainserttime      | commit_timestamp    | orig_etl_jobdate | orig_etl_systime    |"
				+ "";
		
		String values=""+
				"| 101909924 | 25505169  | 2018-04-03 16:54:43 | 101909003 | 101909003  | Check       | Check    | NULL     | SubProcessStart | 9          | 8000137429 | NULL      | 8000137429 | 2018-04-03 16:59:41 | 2018-04-03 16:59:41 | 2018-04-03 16:59:41 | 2018-04-03 20:10:22 | 2018-04-03 20:10:22 | 2018-04-06 10:59:41 | 0        | N         | N    | N       | NULL      | NULL     | NULL        | NULL       | NULL            | NULL       | NULL           | NULL           | 3960    | NULL          | 2018-04-06 10:59:41 | 0           | NULL     | NULL         | Y          | G201804030000000005445 | NULL         | NULL      | G201804030000000005445 | G201804030000000005445 | 2              | 0      | NULL     | 34010060 | 34010608 | 2018-04-03 15:52:03 | 2018-04-03 15:52:03 | NULL        | 8000137429 | NULL       | PDDG201834010608000244 | RDDG320180000010989978 | NULL   | NULL       | NULL       | C_001             | W_001           | NULL          | N        | 袁良高                           | NULL                   | NULL       | NULL         | 3             | 皖HSF001  | DDG      | D         | N          | c18a1c8c5a7f47f5b22833193edd6fee | N         | LJDFAA143A0105923 | A5019372     | NULL    | 1       | NULL    | NULL    | NULL    | NULL    | NULL    | NULL     | NULL     | NULL     | NULL     | NULL     | NULL     | NULL     | NULL     | 安徽省合肥市市辖区绩溪路与金寨路交口 | NULL     | NULL     | NULL     | NULL     | NULL     | NULL     | NULL     | NULL     | NULL     | NULL     | NULL     | NULL     | N        | NULL     | NULL     | NULL     | NULL     | NULL     | NULL     | NULL     | NULL     | NULL     | NULL    | NULL    | NULL    | NULL    | NULL    | NULL    | NULL    | NULL    | NULL    | NULL     | NULL    | NULL    | NULL    | NULL    | NULL    | NULL    | NULL    | NULL    | NULL    | NULL     | NULL     | NULL     | NULL     | NULL     | NULL     | 11   | 0               | NULL              | NULL        | NULL       | NULL       | NULL      | NULL             | I        | 2018-11-13 00:27:57 | 2018-11-13 00:27:57 | 20200808         | 2020-08-08 16:42:25 |"
				+ "";
		this.createJson(tableName, heads, values);
	}
	public void createJson(String tableName,String heads,String values){
		
		String[] headArr=heads.split("\\|");
		String[] valueArr=values.split("\\|");
		Map<String,Object> map=new HashMap<String,Object>();
		Map<String,String> childMap=new HashMap<String,String>();
		
		map.put("owner", "P09AUTOOWNER");
		map.put("tableName", tableName);
		map.put("operationType", "I");
		map.put("columnNum", String.valueOf(headArr.length));
		map.put("opTs", DateUtil.getCurrentDate(DateUtil.DEFAULT_DATE_FORMAT));
		map.put("scn", String.valueOf(DateUtil.getTimeStamp().getTime()));
		map.put("seqid", "0");
		map.put("tranid", "361132523970977726");
		map.put("loaderTime", DateUtil.getCurrentDate(DateUtil.DEFAULT_DATE_FORMAT));
		map.put("rowid", "AAArcyAOPAAL9leAAy");
		map.put("PRIORITY", "A00");
		
		List<Map<String,String>> childList=new ArrayList<Map<String,String>>();
		childList.add(childMap);
		map.put("afterColumnList", childList);
		for (int i = 1 ; i <headArr.length; i ++) {
			String colName=headArr[i];
			String colVal=valueArr[i];
			colName=colName.trim();
			colVal=colVal.trim();
			
			if(StringUtil.isEmpty(colVal)){
				colVal="";
			}
			if(colVal.equals("null")){
				colVal="";
			}
			if(colVal.equals("NULL")){
				colVal="";
			}
			childMap.put(colName.toLowerCase(), colVal);
		}
		
		String json=JSONObject.toJSONString(map);
		System.out.println(json);
	}
	

}

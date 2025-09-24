package com.fulan.data.batch.util;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.StringHelper;
import com.fulan.data.batch.model.SQLEntity;
import org.apache.commons.io.FileUtils;
import org.dom4j.Document;
import org.dom4j.DocumentException;
import org.dom4j.Element;
import org.dom4j.io.SAXReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.lang.reflect.Field;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;


/**
 * @Author: JiangDexiang
 * @Date: 2020/9/19 20:49
 * @Description:
 * @Version: 1.0
 */
public class XmlDigester {
    private static Logger log = LoggerFactory.getLogger(XmlDigester.class);
    /**
     * 从外部文件解析成java对象
     *
     * @param rootPath 根路径
     * @param runFiles 需要读取的文件，多个文件名之间用逗号分隔。
     *                 如果为all表示读取根路径下所有指定类型文件
     * @return <文件名，List<SQLEntity>>
     */
    public static Map<String, List<SQLEntity>> xmlToBeansWithMapByExternalFile(String rootPath, String runFiles) {
        Map<String, List<SQLEntity>> result = new HashMap<>();
        File file = new File(rootPath);
        if (file.isDirectory()) {
            // 获取需要处理的文件集合，这里过滤了需要处理的文件类型
            Collection<File> files = FileUtils.listFiles(file, Constants.DOC_TYPES.split(","), false);

            if (runFiles.equals("all")) {
                files.stream().forEach(f -> {
                    String fullName = f.getName();
                    List<SQLEntity> sqlList = xmlToBeans(f);
                    result.put(fullName, sqlList);
                });
            } else {
                List<String> runFileList = Arrays.asList(runFiles.split(Constants.COMMA));

                files.stream().filter(f -> runFileList.contains(f.getName()))
                        .forEach(f -> {
                            String fullName = f.getName();
                            List<SQLEntity> sqlList = xmlToBeans(f);
                            result.put(fullName, sqlList);
                        });
            }
        } else if (file.isFile()) {
            List<SQLEntity> sqlList = xmlToBeans(file);
            result.put(file.getName(), sqlList);
        }
        return result;
    }

    /**
     * 将XML文件转为java对象
     *
     * @param file 文件
     * @return List<SQLEntity>
     */
    public static List<SQLEntity> xmlToBeans(File file) {
        try {
            String xml = FileUtils.readFileToString(file, Charset.forName("UTF-8"));
            return xmlToBeans(xml);
        } catch (Exception e) {
            log.error(e.getMessage(), e);
        }
        return null;
    }

    /**
     * 将XML字符串转为java对象
     *
     * @param xml xml字符串
     * @return List<SQLEntity>
     */
    public static List<SQLEntity> xmlToBeans(String xml) {
        List<SQLEntity> list = new ArrayList<>();
        SAXReader reader = new SAXReader();
        try {
            Document doc = reader.read(new ByteArrayInputStream(xml.getBytes(Charset.forName("UTF-8"))));
            Element root = doc.getRootElement();

            Field[] fields = SQLEntity.class.getDeclaredFields();
            Iterator iter = root.elementIterator("sql");
            while (iter.hasNext()) {
                Element element = (Element) iter.next();
                SQLEntity instant = SQLEntity.class.newInstance();
                for (Field field : fields) {
                    if (field.getName().equalsIgnoreCase("sql")) {
                        ReflectHelper.invokeSet(instant, field.getName(), element.getText());
                    } else {
                        String attr = element.attributeValue(field.getName());
                        if (field.getName().equals("params") && StringHelper.isNotBlank(attr)) {

                            List<String> params = Arrays.asList(attr.split(","));
                            Properties properties = new Properties();
                            for (String param : params) {
                                String key = param.split(":")[0];
                                String value = param.split(":")[1];
                                properties.setProperty(key, value);
                            }
                            ReflectHelper.invokeSet(instant, field.getName(), properties);
                        } else if("int".equalsIgnoreCase(field.getType().getName())){
                            ReflectHelper.invokeSet(instant, field.getName(), Integer.valueOf(attr));
                        }else {
                            ReflectHelper.invokeSet(instant, field.getName(), attr);
                        }
                    }
                }
                list.add(instant);
            }
        } catch (DocumentException e) {
            log.error(e.getMessage(), e);
        } catch (IllegalAccessException e) {
            log.error(e.getMessage(), e);
        } catch (InstantiationException e) {
            log.error(e.getMessage(), e);
        }
        Collections.sort(list);
        return list;
    }
}

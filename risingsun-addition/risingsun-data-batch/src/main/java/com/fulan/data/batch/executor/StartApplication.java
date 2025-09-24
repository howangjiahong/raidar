package com.fulan.data.batch.executor;

import com.fulan.core.base.constants.Constants;
import com.fulan.data.batch.service.AbstractService;
import com.fulan.data.batch.service.ServiceFactory;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.CommandLineParser;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Option;
import org.apache.commons.cli.OptionBuilder;
import org.apache.commons.cli.Options;
import org.apache.commons.cli.ParseException;
import org.apache.commons.cli.PosixParser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.Properties;

/**
 * @Author: JiangDexiang
 * @Date: 2020/9/19 10:36
 * @Description: 批量任务执行
 * @Version: 1.0
 */
public class StartApplication {
    private static final Logger logger = LoggerFactory.getLogger(StartApplication.class);
    public static void main(String[] args) {
        // 参数解析
        Properties properties = initOptions(args);

        try {
            AbstractService actualService = ServiceFactory.getActualService(properties.getProperty(Constants.SERVICE_NAME));
            actualService.process(properties);
        } catch (ClassNotFoundException e) {
            logger.error(e.getMessage(), e);
        } catch (Exception e) {
            logger.error(e.getMessage(), e);
        }
    }

    public static Properties initOptions(String[] args) {
        Options options = new Options();
        Properties properties = new Properties();

        Option setHelp = OptionBuilder.withDescription("帮助信息.")
                .isRequired(false)
                .hasArg(false)
                .withLongOpt("help")
                .create("h");

        Option setEnv = OptionBuilder.withDescription("使用环境，默认为act。")
                .isRequired(false)
                .hasArg()
                .withLongOpt("env")
                .create("e");

        Option setService = OptionBuilder.withDescription("使用的功能名称(GetJsonByLostOffset,SendJsonToKafka,ConvertJsonByHive)")
                .isRequired(false)
                .hasArg()
                .withLongOpt("service")
                .create("s");

        Option setPath = OptionBuilder.withDescription("需要读取执行SQL文件的目录。")
                .isRequired(false)
                .hasArg()
                .withLongOpt("path")
                .create("p");

        Option setFile = OptionBuilder.withDescription("这个参数是要执行的SQL文件名，在多个文件名之间用逗号分隔。此参数没有表示使用目录下所有xml文件。")
                .isRequired(false)
                .hasArg()
                .withLongOpt("file")
                .create("f");

        Option setAppName = OptionBuilder.withDescription("Spark应用名称，默认使用serviceName参数值。")
                .isRequired(false)
                .hasArg()
                .withLongOpt("name")
                .create("n");

        Option setDateTime = OptionBuilder.withDescription("程序数据时间  默认T+1")
                .isRequired(false)
                .hasArg()
                .withLongOpt("datetime")
                .create("d");

        Option setMaster = OptionBuilder.withDescription("集群运行模式")
                .isRequired(false)
                .hasArg()
                .withLongOpt("master")
                .create("m");

        Option setMaxPollRecords = OptionBuilder.withDescription("max.poll.records")
                .isRequired(false)
                .hasArg()
                .withLongOpt("records")
                .create("r");


        options.addOption(setHelp);
        options.addOption(setEnv);
        options.addOption(setService);
        options.addOption(setPath);
        options.addOption(setFile);
        options.addOption(setAppName);
        options.addOption(setDateTime);
        options.addOption(setMaster);
        options.addOption(setMaxPollRecords);

        CommandLineParser cmd = new PosixParser();
        try {
            CommandLine line = cmd.parse(options, args);
            if (line.hasOption("h")) {
                HelpFormatter formatter = new HelpFormatter();
                formatter.printHelp("StartApplication", options, true);
            }
            if (line.hasOption("e")) {
                properties.setProperty(Constants.ENV, line.getOptionValue("e", "act").trim());
            }else{
                properties.setProperty(Constants.ENV, "local");
            }
            if (line.hasOption("s")) {
                properties.setProperty(Constants.SERVICE_NAME, line.getOptionValue("s").trim());
            }
            if (line.hasOption("p")) {
                properties.setProperty(Constants.ROOT_PATH, line.getOptionValue("p").trim());
            }
            if (line.hasOption("f")) {
                properties.setProperty(Constants.FILES, line.getOptionValue("f").trim());
            }
            if (line.hasOption("n")) {
                properties.setProperty(Constants.APP_NAME, line.getOptionValue("n").trim());
            }
            if (line.hasOption("m")) {
                properties.setProperty(Constants.MASTER, line.getOptionValue("m").trim());
            }
            if (line.hasOption("r")) {
                properties.setProperty(Constants.MAX_POLL_RECORDS, line.getOptionValue("r").trim());
            }
        } catch (ParseException e) {
            HelpFormatter formatter = new HelpFormatter();
            formatter.printHelp("StartApplication", options, true);
        }
        return properties;
    }
}

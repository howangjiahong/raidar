package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang3.StringUtils;

/**
 * @CLASSNAME ConvertProvinceCodeHandler
 * @DESCRIPTION TODO
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/3/26 2:42
 * @VSERSION 1.0
 **/
public class ConvertProvinceCodeHandler extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
      String provinceCode = params[0][0];
      String cityCode = params[1][0];

        /**
         * 城市型分公司进行省的区域代码转换
         */
        cityCode = StringUtils.defaultIfEmpty(cityCode, Constants.SPACE);
        switch (cityCode) {
            case "210200":
                provinceCode = "210200";
                break; //--大连分公司
            case "320500":
                provinceCode = "320500";
                break; //--苏州分公司
            case "320200":
                provinceCode = "320200";
                break; //--无锡分公司
            case "330200":
                provinceCode = "330200";
                break; //--宁波分公司
            case "350200":
                provinceCode = "350200";
                break; //--厦门分公司
            case "370200":
                provinceCode = "370200";
                break; //--青岛分公司
            case "441900":
                provinceCode = "441900";
                break; //--东莞分公司
            case "440300":
                provinceCode = "440300";
                break; //--深圳分公司
            default:
                break;
        }
        return provinceCode;
    }
}

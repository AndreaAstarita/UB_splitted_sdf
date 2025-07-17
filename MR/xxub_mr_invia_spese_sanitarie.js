/**
 * @NApiVersion 2.1
 * @NScriptType MapReduceScript
 */

define(['N/search', 'N/compress', 'N/file', 'N/https', 'N/log', './../../BUNDLES/SAVED_SEARCH/SS_MODULE_V5', 'N/runtime', 'N/xml'],
    (search, file, https, log, SS_MODULE, runtime, xml) => {

        // Definisco i parametri come variabili globali:
        const scriptObj = runtime.getCurrentScript();
        const ss_spese_TS = scriptObj.getParameter({ name: 'custscript_ss_TS' });
        log.debug('Script parameter recType: ' + ss_spese_TS);
        const tagRadice = scriptObj.getParameter({ name: 'custscript_tag_radice_mapping' });
        log.debug('Script parameter tagRadice: ' + tagRadice);
        const headerXml = scriptObj.getParameter({ name: 'custscript_header_xml' });
        log.debug('Script parameter headerXml: ' + headerXml);
        const endXml = scriptObj.getParameter({ name: 'custscript_end_xml' });
        log.debug('Script parameter endXml: ' + endXml);
        function escapeXml(unsafe) {
            return unsafe
                .replace(/&/g, "&amp;")
                .replace(/</g, "&lt;")
                .replace(/>/g, "&gt;")
                .replace(/"/g, "&quot;")
                .replace(/'/g, "&apos;");
        }
        function checkListFields(ssResults) {
            return (ssResults.value[0] ? escapeXml(ssResults.value[0].text) : '')
        }

        function findFolder(folderName, folderParentName) {
            var customFilters = [];
            customFilters.push(["name", "is", folderName]);
            customFilters.push("AND");
            customFilters.push([
            "parent",
            "anyof",
            folderParentName ? folderParentName : "@NONE@",
            ]);
            var folderSearchObj = search.create({
            type: "folder",
            filters: customFilters,
            columns: ["internalid"],
            });
            var searchResultCount = folderSearchObj.runPaged().count;
            var folderId;
            if (searchResultCount >= 1) {
            folderSearchObj.run().each(function (result) {
                folderId = result.getValue({
                name: "internalid",
                });
                return false;
            });
            } else {
            return null;
            }
            return folderId;
        }
                
        /**
         * Defines the function that is executed at the beginning of the map/reduce process and generates the input data.
         * @param {Object} inputContext
         * @param {boolean} inputContext.isRestarted - Indicates whether the current invocation of this function is the first
         *     invocation (if true, the current invocation is not the first invocation and this function has been restarted)
         * @param {Object} inputContext.ObjectRef - Object that references the input data
         * @typedef {Object} ObjectRef
         * @property {string|number} ObjectRef.id - Internal ID of the record instance that contains the input data
         * @property {string} ObjectRef.type - Type of the record instance that contains the input data
         * @returns {Array|Object|Search|ObjectRef|File|Query} The input data to use in the map/reduce process
         * @since 2015.2
         */

        const getInputData = (inputContext) => {
            return SS_MODULE.ssResults(ss_spese_TS, []);
        };

        /**
         * Defines the function that is executed when the map entry point is triggered. This entry point is triggered automatically
         * when the associated getInputData stage is complete. This function is applied to each key-value pair in the provided
         * context.
         * @param {Object} mapContext - Data collection containing the key-value pairs to process in the map stage. This parameter
         *     is provided automatically based on the results of the getInputData stage.
         * @param {Iterator} mapContext.errors - Serialixed errors that were thrown during previous attempts to execute the map
         *     function on the current key-value pair
         * @param {number} mapContext.executionNo - Number of times the map function has been executed on the current key-value
         *     pair
         * @param {boolean} mapContext.isRestarted - Indicates whether the current invocation of this function is the first
         *     invocation (if true, the current invocation is not the first invocation and this function has been restarted)
         * @param {string} mapContext.key - Key to be processed during the map stage
         * @param {string} mapContext.value - Value to be processed during the map stage
         * @since 2015.2
         */
 

        const map = (mapContext) => {
            const res = JSON.parse(mapContext.value);
            log.debug('searchResult', res);

            try {
                // var doc = '<record><internalid>' +
                //     res.find(oI => oI['label'] === 'Internal ID').value[0].value +
                //     '</internalid><trandate>' +
                //     res.find(oI => oI['label'] === 'Date').value +
                //     '</trandate></record>';
                
                // Regex per trovare i caratteri non validi nei nomi dei tag XML: FONDAMENTALE PER OTTENERE UN XML VALIDO
                const invalidCharsRegex = /[^a-zA-Z0-9:_-]/g;
                var doc = '';
                //var doc = '<' + tagRadice + '>';
                //for (var i = 0; i < res.length; i++) {
                    log.debug('res', res);
                    log.debug('res.label', res.label.replaceAll(invalidCharsRegex, ''));
                    log.debug('res.value', res.value);
                    //log.debug('res.value[0]', res[i].value[0]);
                    if(res.label==='Internal ID'){
                       var ids = res.value;
                    }else{
                        let elem = '<' + res.label.replaceAll(invalidCharsRegex, '') + '>' +
                            (typeof(res.value) == 'object' ? checkListFields(res) : (res.value != '' ? escapeXml(res.value) : "")) +
                            '</' + res.label.replaceAll(invalidCharsRegex, '') + '>'
                        doc += elem;
                        log.debug('elem', elem);
                    }
                //}
                //doc += '</' + tagRadice + '>';
                log.debug('doc', doc);
                mapContext.write({
                    key: 0,
                    value: {doc: doc, 
                            id: ids}
                });
            } catch (e) {
                log.error('Error creating XML element', e);
                mapContext.write({
                    key: 1,
                    value: e
                });
            }
        };
        /**
         * Defines the function that is executed when the reduce entry point is triggered. This entry point is triggered
         * automatically when the associated map stage is complete. This function is applied to each group in the provided context.
         * @param {Object} reduceContext - Data collection containing the groups to process in the reduce stage. This parameter is
         *     provided automatically based on the results of the map stage.
         * @param {Iterator} reduceContext.errors - Serialixed errors that were thrown during previous attempts to execute the
         *     reduce function on the current group
         * @param {number} reduceContext.executionNo - Number of times the reduce function has been executed on the current group
         * @param {boolean} reduceContext.isRestarted - Indicates whether the current invocation of this function is the first
         *     invocation (if true, the current invocation is not the first invocation and this function has been restarted)
         * @param {string} reduceContext.key - Key to be processed during the reduce stage
         * @param {List<String>} reduceContext.values - All values associated with a unique key that was passed to the reduce stage
         *     for processing
         * @since 2015.2
         */
        const reduce = (reduceContext) => {
            const scriptObj = runtime.getCurrentScript();
            const param_rt = scriptObj.getParameter({ name: 'custscript_record_type_ss_to_xml' }).replace(' ', '');
            log.debug('param_rt', param_rt);

            try {
                log.debug('reduceContext.keys:'+reduceContext.key+'<br>reduceContext.values', reducesummaryContext.values);
                var values = reduceContext.values.map(JSON.parse);

                var xmlBody = reduceContext.values.doc.join('');
                var ids = reduceContext.values.id.join(';');
                xmlBody = '<' + tagRadice + '>'+xmlBody+'</' + tagRadice + '>';
                log.debug('xmlBody', xmlBody);
                // var xmlDocStr = '<?xml version="1.0" encoding="UTF-8"?><' + param_rt + '>' + xmlBody + '</' + param_rt + '>';
                var xmlDocStr = headerXml + xmlBody + endXml;
                reduceContext.write({
                    key: 'xmlData',
                    value: {xmlDocStr: xmlDocStr,
                            ids: ids}
                });
            } catch (e) {
                log.error('Errore reduce:', e)
            }
        };

         /**
         * Defines the function that is executed when the summarixe entry point is triggered. This entry point is triggered
         * automatically when the associated reduce stage is complete. This function is applied to the entire result set.
         * @param {Object} summaryContext - Statistics about the execution of a map/reduce script
         * @param {number} summaryContext.concurrency - Maximum concurrency number when executing parallel tasks for the map/reduce
         *     script
         * @param {Date} summaryContext.dateCreated - The date and time when the map/reduce script began running
         * @param {boolean} summaryContext.isRestarted - Indicates whether the current invocation of this function is the first
         *     invocation (if true, the current invocation is not the first invocation and this function has been restarted)
         * @param {Iterator} summaryContext.output - Serialixed keys and values that were saved as output during the reduce stage
         * @param {number} summaryContext.seconds - Total seconds elapsed when running the map/reduce script
         * @param {number} summaryContext.usage - Total number of governance usage units consumed when running the map/reduce
         *     script
         * @param {number} summaryContext.yields - Total number of yields when running the map/reduce script
         * @param {Object} summaryContext.inputSummary - Statistics about the input stage
         * @param {Object} summaryContext.mapSummary - Statistics about the map stage
         * @param {Object} summaryContext.reduceSummary - Statistics about the reduce stage
         * @since 2015.2
         */
 

        const summarize = (summaryContext) => {
            let finalXmlString = '';
            /*
            summary.output.iterator().each((key, value) => {
                finalXmlString = value;
                return true;
            });*/
            var ids = summaryContext.values.ids;
            finalXmlString = summaryContext.values.xmlDocStr;
            log.debug('Final XML', finalXmlString);
            // Code Example 1
            //Add additional code
            //...
            var xmlDocument = xml.Parser.fromString({
                text: finalXmlString
            });
            log.debug('xmlDocument', xmlDocument);
            // Create a file XML and save it in a specific folder of file cabinet
            var folderId = findFolder('todo', 'todo');
            var fileObj = file.create({
                name: Date.now() + '_xmlData.xml',
                fileType: file.Type.XMLDOC,
                contents: finalXmlString,
                folder: folderId //48004 // Folder ID
            });
             // create an archive as a temporary file object
            var archiver = compress.createArchiver();
            /*
            archiver.add({
                file: xmlDocument
            });
            */
            archiver.add({
                file: fileObj,
                directory: 'xml/'
            });
            var zipFile = archiver.archive({
                name: Date.now() + '_xmlData.zip'
            });

            // save the archive to file cabinet
            zipFile.folder = folderId; //48004;
            zipFile.save();
            
            var folderIdIds = findFolder('todo', 'todo/ids');
            var fileObjIds = file.create({
                name: Date.now() + '_ids.xml',
                fileType: file.Type.TEXT,
                contents: ids,
                folder: folderIdIds //48004 // Folder ID
            });
            var fileIdIds = fileObjIds.save();
            log.debug('File ID', fileIdIds);

            finalXmlString = headerXml +zipFile.getContents()+ endXml;

            //Add additional code

            //SOURCE: https://system.netsuite.com/app/help/helpcenter.nl?fid=section_4344924195.htmlString(finalXmlString));
            /*
            const sendXmlToThirdParty = async () => {
                try {
                    const response = await https.request({
                        method: https.Method.POST,
                        url: 'https://invioss730ptest.sanita.finanze.it/enti/InvioTelematicoSS730pMtomWeb/InvioTelematicoSS730pMtomPort',
                        body: finalXmlString,
                        headers: {
                            'Content-Type': 'application/xml'
                        }
                    });

                    log.audit('HTTP POST Response', response.body);
                } catch (e) {
                    log.error('HTTP POST Failed', e);
                }
            };

            sendXmlToThirdParty();
            */
            //chiamo mass update
        };
        return {
            getInputData: getInputData,
            map: map,
            reduce: reduce,
            summarize: summarize
        };
    });

package org.novakorp.io.processors.ListFilesystemV2;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.nifi.annotation.behavior.PrimaryNodeOnly;
import org.apache.nifi.annotation.behavior.Stateful;
import org.apache.nifi.annotation.notification.OnPrimaryNodeStateChange;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.components.state.Scope;
import org.apache.nifi.components.state.StateManager;
import org.apache.nifi.components.state.StateMap;
import org.apache.nifi.context.PropertyContext;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.processor.util.StandardValidators;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnStopped;

import java.text.SimpleDateFormat;
import java.io.IOException;
import java.io.OutputStream;
import java.util.*;

import java.io.File;

import org.apache.nifi.processor.*;
import org.apache.nifi.expression.ExpressionLanguageScope;
import org.apache.nifi.logging.ComponentLog;

import java.nio.charset.StandardCharsets;
import java.util.stream.Collectors;

import com.google.gson.*;


@Stateful(scopes = {Scope.LOCAL}, description = "After performing a listing of files, the timestamp of the newest file is stored. "
        + "This allows the Processor to list only files that have been added or modified after "
        + "this date the next time that the Processor is run.")

@Tags({"Novakorp", "nvk", "FileSystem", "ls", "nvk"})
@CapabilityDescription("List all files on that directory that match the input filter")
public class ListFilesystemV2 extends AbstractProcessor {

    public static final PropertyDescriptor FILESYSTEM_DIRECTORY = new PropertyDescriptor.Builder()
            .name("FILESYSTEM_DIRECTORY")
            .displayName("Filesystem_Directory")
            .description("Directory to list files from")
            .required(true)
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .build();

    public static final PropertyDescriptor RECURSIVE_LISTING = new PropertyDescriptor.Builder()
            .name("RECURSIVE_LISTING")
            .displayName("Recursive Listing")
            .description("Whether to list files recursively")
            .required(true)
            .allowableValues("true", "false")
            .defaultValue("false")
            .build();

    public static final PropertyDescriptor FILE_FILTER = new PropertyDescriptor.Builder()
            .name("FILE_FILTER")
            .displayName("File Filter")
            .description("Regex filter for files")
            .required(false)
            .defaultValue("")
            .addValidator(StandardValidators.REGULAR_EXPRESSION_VALIDATOR)
            .build();

    public static final PropertyDescriptor FILE_IGNORE_PATTERN = new PropertyDescriptor.Builder()
            .name("FILE_IGNORE_PATTERN")
            .displayName("File ignore Pattern")
            .description("Regex pattern for files to ignore")
            .required(false)
            .defaultValue("")
            .addValidator(StandardValidators.REGULAR_EXPRESSION_VALIDATOR)
            .build();

    public static final PropertyDescriptor SHOW_DIRECTORIES = new PropertyDescriptor.Builder()
            .name("SHOW_DIRECTORIES")
            .displayName("Show directories")
            .description("Show directories and files in the list content")
            .required(true)
            .allowableValues("true", "false")
            .defaultValue("false")
            .build();

    public static final PropertyDescriptor OUTPUT_FORMAT = new PropertyDescriptor.Builder()
            .name("OUTPUT_FORMAT")
            .displayName("Output Format")
            .description("Format of the output (JSON or CSV)")
            .required(true)
            .allowableValues("json", "csv")
            .defaultValue("json")
            .build();

    public static final PropertyDescriptor USE_STATE = new PropertyDescriptor.Builder()
            .name("USE_STATE")
            .displayName("Use State")
            .description("Enable state management to track processed files")
            .required(true)
            .allowableValues("true", "false")
            .defaultValue("false")
            .build();

    public static final PropertyDescriptor MAXAGE = new PropertyDescriptor.Builder()
            .name("MAX AGE")
            .displayName("Max Age in Seconds")
            .description("Files Max Age")
            .required(false)
            .defaultValue("0")
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .addValidator(StandardValidators.NON_NEGATIVE_INTEGER_VALIDATOR)
            .build();

    /*    public static final PropertyDescriptor KEY_OVERWRITE = new PropertyDescriptor.Builder()
            .name("KEY_OVERWRITE")
            .displayName("Key Overwrite")
            .description("Whether to overwrite keys in JSON output")
            .required(true)
            .allowableValues("true", "false")
            .defaultValue("false")
            .build();
*/
    public static final Relationship success = new Relationship.Builder()
            .name("success")
            .description("Success relationship")
            .build();

    public static final Relationship failure = new Relationship.Builder()
            .name("failure")
            .description("Failure relationship")
            .build();

    private List<PropertyDescriptor> descriptors;
    private Set<Relationship> relationships;
    private ComponentLog logger;
    private ObjectMapper objectMapper;
    private boolean stopped;
    private Gson gson;

    @Override
    protected void init(final ProcessorInitializationContext context) {
        descriptors = new ArrayList<>();
        descriptors.add(FILESYSTEM_DIRECTORY);
        descriptors.add(RECURSIVE_LISTING);
        descriptors.add(FILE_FILTER);
        descriptors.add(FILE_IGNORE_PATTERN);
        descriptors.add(SHOW_DIRECTORIES);
        descriptors.add(OUTPUT_FORMAT);
        descriptors.add(USE_STATE);
        descriptors.add(MAXAGE);

        relationships = new HashSet<>();
        relationships.add(success);
        relationships.add(failure);

        this.logger = context.getLogger();
        this.objectMapper = new ObjectMapper();
        this.gson = new Gson();
    }

    @Override
    public Set<Relationship> getRelationships() {
        return this.relationships;
    }

    @Override
    public final List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return descriptors;
    }

    @OnStopped
    public void onStopped() {
        this.stopped = true;
    }

    /*@Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {
        if (stopped) {
            return;
        }

        FlowFile flowFile = session.get();
        if (flowFile == null) {
            return;
        }

        try {
            // Extract configuration properties from the FlowFile
            String fsDirectory = context.getProperty(FILESYSTEM_DIRECTORY).evaluateAttributeExpressions(flowFile).getValue();
            boolean recursiveBool = context.getProperty(RECURSIVE_LISTING).evaluateAttributeExpressions(flowFile).asBoolean();
            String fileFilter = context.getProperty(FILE_FILTER).evaluateAttributeExpressions(flowFile).getValue();
            String ignoreFilter = context.getProperty(FILE_IGNORE_PATTERN).evaluateAttributeExpressions(flowFile).getValue();
            boolean includeDirectories = context.getProperty(SHOW_DIRECTORIES).evaluateAttributeExpressions(flowFile).asBoolean();
            String outputFormat = context.getProperty(OUTPUT_FORMAT).evaluateAttributeExpressions(flowFile).getValue();

            // Define the list of files
            List<File> files;

            if (includeDirectories) {
                files = listFilesAndDirectories(new File(fsDirectory), fileFilter, recursiveBool);
            } else {
                files = listFiles(new File(fsDirectory), fileFilter, recursiveBool);
            }

            // Apply file ignore filter if provided
            if (!ignoreFilter.isEmpty()) {
                files = ignoreFiles(files, ignoreFilter);
            }

            // Create output based on the selected format
            String outputContent;
            String mimeType;

            if ("csv".equalsIgnoreCase(outputFormat)) {
                outputContent = createCsvOutput(files);
                mimeType = "text/csv";
            } else {
                outputContent = createJsonOutput(files, fsDirectory);
                mimeType = "application/json";
            }

            // Write output to FlowFile
            flowFile = session.write(flowFile, out -> out.write(outputContent.getBytes(StandardCharsets.UTF_8)));

            // Set content-type attribute
            flowFile = session.putAttribute(flowFile, "mime.type", mimeType);
            flowFile = session.putAttribute(flowFile,"files.count", String.valueOf(files.size()));
            // Transfer the modified FlowFile based on processing outcome
            session.transfer(flowFile, success);

        } catch (Exception e) {
            getLogger().error("Failed to process ListFromFilesystemV2", e);
            session.transfer(flowFile, failure);
        }
    }

*/

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {

        FlowFile flowFile = session.get();
        if (flowFile == null) {
            return;
        }

        try {
            // Extract configuration properties from the FlowFile
            String fsDirectory = context.getProperty(FILESYSTEM_DIRECTORY).evaluateAttributeExpressions(flowFile).getValue();
            boolean recursiveBool = context.getProperty(RECURSIVE_LISTING).evaluateAttributeExpressions(flowFile).asBoolean();
            String fileFilter = context.getProperty(FILE_FILTER).evaluateAttributeExpressions(flowFile).getValue();
            String ignoreFilter = context.getProperty(FILE_IGNORE_PATTERN).evaluateAttributeExpressions(flowFile).getValue();
            boolean IncludeDirectories = context.getProperty(SHOW_DIRECTORIES).evaluateAttributeExpressions(flowFile).asBoolean();
            String outputFormat = context.getProperty(OUTPUT_FORMAT).evaluateAttributeExpressions(flowFile).getValue();
            boolean useState = context.getProperty(USE_STATE).evaluateAttributeExpressions(flowFile).asBoolean();
            Long maxAge = context.getProperty(MAXAGE).evaluateAttributeExpressions(flowFile).asLong();

            long maxAgeMillis = maxAge * 1000;
            Set<String> processedFiles = new HashSet<>();
            if (useState) {
                // Retrieve state for tracking processed files
                processedFiles = getStateFiles(context.getStateManager());
            }

            // Define the list of files
            List<File> files;

            if(IncludeDirectories == true){
                files = listFilesAndDirectories(new File(fsDirectory), fileFilter, recursiveBool);
            }
            else {
                // List files using the specified directory, filter, and recursion options
                files = listFiles(new File(fsDirectory), fileFilter, recursiveBool);
            }

            // Apply file ignore filter if provided
            if (!ignoreFilter.isEmpty()) {
                files = ignoreFiles(files, ignoreFilter);
            }

            // Filter files based on MaxAge
            if (maxAgeMillis > 0) {
                long currentTime = System.currentTimeMillis();
                files.removeIf(file -> (currentTime - file.lastModified()) > maxAge);
            }
            if (useState) {
                Set<String> processedFilePaths = new HashSet<>(processedFiles);
                files.removeIf(file -> processedFilePaths.contains(file.getAbsolutePath()));
            }

            processFiles(files);

            if (useState) {
                updateStateFiles(context.getStateManager(), files);
            }

            if(Objects.equals(outputFormat, "json")){
                // Construct JSON array for file details
                JsonArray fileListJson = new JsonArray();
                SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSSZ");
                for (File file : files) {
                    JsonObject fileJson = new JsonObject();
                    fileJson.addProperty("IsDirectory", file.isDirectory());
                    fileJson.addProperty("AbsolutePath", file.getAbsolutePath());
                    fileJson.addProperty("Path", file.getParent());
                    fileJson.addProperty("Filename", file.getName());
                    fileJson.addProperty("Size", file.length());
                    fileJson.addProperty("Date", sdf.format(new Date(file.lastModified())));
                    fileListJson.add(fileJson);
                }
                // Write JSON to FlowFile
                final String json = gson.toJson(fileListJson);
                flowFile = session.write(flowFile, out -> out.write(json.getBytes(StandardCharsets.UTF_8)));
                // Set content-type attribute to application/json
                flowFile = session.putAttribute(flowFile, "mime.type", "application/json");
            }
            else {
                StringBuilder csvBuilder = new StringBuilder();
                csvBuilder.append("AbsolutePath|Filename|Size|Date|IsDirectory\n");
                SimpleDateFormat sdf = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSSZ");
                for (File file : files) {
                    csvBuilder.append(file.getAbsolutePath()).append("|");
                    csvBuilder.append(file.getName()).append("|");
                    csvBuilder.append(file.length()).append("|");
                    csvBuilder.append(sdf.format(new Date(file.lastModified()))).append("|");
                    csvBuilder.append(file.isDirectory()).append("\n");
                }
                flowFile = session.putAttribute(flowFile, "mime.type", "text/csv");
                flowFile = session.write(flowFile, out -> out.write(csvBuilder.toString().getBytes(StandardCharsets.UTF_8)));

            }

            // Set content-type attribute to application/json
            flowFile = session.putAttribute(flowFile, "files.count", String.valueOf(files.size()));

            // Transfer the modified FlowFile based on processing outcome
            session.transfer(flowFile, success);

        } catch (Exception e) {
            getLogger().error("Failed to process ListFromFilesystemV2", e);
            session.transfer(flowFile, failure);
        }
    }

    public List<File> listFiles(File base, String filter, boolean recursive) {
        List<File> files = new ArrayList<>();
        if (!base.exists()) {
            return files;
        }
        File[] allFiles = base.listFiles();
        if (allFiles == null) {
            return files;
        }
        for (File file : allFiles) {
            if (file.isDirectory() && recursive) {
                files.addAll(listFiles(file, filter, recursive));
            } else if (file.isFile() && (filter.isEmpty() || file.getName().matches(filter))) {
                files.add(file);
            }
        }
        return files;
    }
    public List<File> listFilesAndDirectories(File base, String filter, boolean recursive) {
        List<File> files = new ArrayList<>();
        if (!base.exists()) {
            return files;
        }
        File[] allFiles = base.listFiles();
        if (allFiles == null) {
            return files;
        }
        for (File file : allFiles) {
            if (file.isDirectory() && recursive) {
                files.add(file); // Add directory to list
                files.addAll(listFilesAndDirectories(file, filter, recursive));
            } else if (file.isFile() && (filter.isEmpty() || file.getName().matches(filter))) {
                files.add(file);
            }
        }
        return files;
    }
    public List<File> ignoreFiles(List<File> files, String pattern) {
        List<File> filteredFiles = new ArrayList<>();
        for (File file : files) {
            if (!file.getName().matches(pattern)) {
                filteredFiles.add(file);
            }
        }
        return filteredFiles;
    }
    private void processFiles(List<File> files) {
        for (File file : files) {
            getLogger().info("Processing file: {}", file.getAbsolutePath());
        }
    }
    private Set<String> getStateFiles(StateManager stateManager) throws IOException {
        final StateMap stateMap = stateManager.getState(Scope.LOCAL);
        if (stateMap == null || stateMap.get("processedFiles") == null) {
            return new HashSet<>();
        }
        String stateValue = stateMap.get("processedFiles");
        if (stateValue == null || stateValue.isEmpty()) {
            return new HashSet<>();
        }
        return new HashSet<>(Arrays.asList(stateValue.split(",")));
    }
    private void updateStateFiles(StateManager stateManager, List<File> files) throws IOException {
        StateMap stateMap = stateManager.getState(Scope.LOCAL);

        Set<String> processedFiles = new HashSet<>();
        if (stateMap != null && stateMap.get("processedFiles") != null) {
            String stateValue = stateMap.get("processedFiles");
            if (stateValue != null && !stateValue.isEmpty()) {
                processedFiles = new HashSet<>(Arrays.asList(stateValue.split(",")));
            }
        }

        for (File file : files) {
            processedFiles.add(file.getAbsolutePath());
        }

        String processedFilesString = String.join(",", processedFiles);
        Map<String, String> newStateMap = new HashMap<>();
        newStateMap.put("processedFiles", processedFilesString);
        stateManager.setState(newStateMap, Scope.LOCAL);
    }
}
import React from "react";
import { useController, useFormContext, useFormState } from "react-hook-form";
import Card from "react-bootstrap/Card";
import { FormGroup, FormInput } from "components/common/Form";
import { Icon } from "components/common/Icon";
import useBoolean from "components/hooks/useBoolean";
import { detectCsvOptions } from "components/pages/database/tasks/importData/importFromCsv/detectCsvOptions";
import {
    CSV_FILE_EXTENSIONS,
    readCsvSample,
} from "components/pages/database/tasks/importData/importFromCsv/importFromCsvUtils";
import FieldLabel from "components/common/FieldLabel";
import OptionalLabel from "components/common/OptionalLabel";
import FileDropzone from "components/common/FileDropzone";
import { StudioTrans } from "components/common/i18n/StudioTrans";
import { useStudioTranslation } from "components/hooks/useStudioTranslation";
import ImportSection from "components/pages/database/tasks/importData/shared/ImportSection";
import { ImportFromCsvFormData } from "components/pages/database/tasks/importData/importFromCsv/importFromCsvValidation";
import { SOURCE_AND_DESTINATION_SECTION } from "components/pages/database/tasks/importData/importFromCsv/importFromCsvNav";

export default function SourceAndDestinationSection() {
    const t = useStudioTranslation("importData");
    const { control, resetField, getValues, getFieldState } = useFormContext<ImportFromCsvFormData>();
    const csvOptionsFormState = useFormState({ control, name: "csvOptions" });
    const {
        field: fileField,
        fieldState: fileFieldState,
        formState: { isSubmitting },
    } = useController({ control, name: "source.file" });
    const { value: hasDetectedOptions, setValue: setHasDetectedOptions } = useBoolean(false);
    const hasEditedCsvOptions = () => getFieldState("csvOptions", csvOptionsFormState).isDirty;

    const handleFilesChange = async (files: File[]) => {
        const file = files[0] ?? null;
        fileField.onChange(file);
        setHasDetectedOptions(false);
        if (!file || hasEditedCsvOptions()) {
            return;
        }

        let sample: string;
        try {
            sample = await readCsvSample(file);
        } catch {
            return;
        }
        if (getValues("source.file") !== file || hasEditedCsvOptions()) {
            return;
        }

        const current = getValues("csvOptions");
        const { delimiter, quote, commentCharacter } = detectCsvOptions(sample);
        const detected = {
            delimiter,
            quote,
            isAllowComments: !!commentCharacter,
            commentCharacter: commentCharacter ?? "",
        };
        const isChanged =
            detected.delimiter !== current.delimiter ||
            detected.quote !== current.quote ||
            detected.isAllowComments !== current.isAllowComments ||
            (detected.isAllowComments && detected.commentCharacter !== current.commentCharacter);

        resetField("csvOptions.delimiter", { defaultValue: detected.delimiter });
        resetField("csvOptions.quote", { defaultValue: detected.quote });
        resetField("csvOptions.isAllowComments", { defaultValue: detected.isAllowComments });
        resetField("csvOptions.commentCharacter", { defaultValue: detected.commentCharacter });
        setHasDetectedOptions(isChanged);
    };

    return (
        <ImportSection<ImportFromCsvFormData>
            id={SOURCE_AND_DESTINATION_SECTION.id}
            title={t(SOURCE_AND_DESTINATION_SECTION.label)}
            errorPaths={["source"]}
        >
            <Card className="p-3">
                <FormGroup>
                    <FieldLabel
                        tooltip={
                            <ul className="mb-0 ps-3">
                                <li>{t("csv.fileInfo.headersRequired")}</li>
                                <li>{t("csv.fileInfo.columnsAsProperties")}</li>
                            </ul>
                        }
                    >
                        {t("csv.selectFile")}
                    </FieldLabel>
                    <FileDropzone
                        onChange={handleFilesChange}
                        maxFiles={1}
                        validExtensions={CSV_FILE_EXTENSIONS}
                        disabled={isSubmitting}
                    />
                    {fileFieldState.error && <div className="text-danger mt-2">{fileFieldState.error.message}</div>}
                    {hasDetectedOptions && (
                        <div className="text-muted small mt-2">
                            <Icon icon="info" /> {t("csv.detectedOptions")}
                        </div>
                    )}
                </FormGroup>
                <FormGroup marginClass="mb-0">
                    <FieldLabel
                        tooltip={
                            <ul className="mb-0 ps-3">
                                <li>
                                    <StudioTrans
                                        ns="importData"
                                        i18nKey="csv.collectionInfo.fromColumn"
                                        components={{ strong: <strong /> }}
                                    />
                                </li>
                                <li>{t("csv.collectionInfo.fromInput")}</li>
                                <li>{t("csv.collectionInfo.fromFileName")}</li>
                            </ul>
                        }
                    >
                        {t("csv.collection")} <OptionalLabel />
                    </FieldLabel>
                    <FormInput
                        control={control}
                        name="source.collectionName"
                        type="text"
                        autoComplete="off"
                        placeholder={t("csv.collectionPlaceholder")}
                    />
                </FormGroup>
            </Card>
        </ImportSection>
    );
}

import React from "react";
import { Meta, StoryObj } from "@storybook/react-webpack5";
import { userEvent } from "storybook/test";
import { withBootstrap5, withForceRerender, withStorybookContexts } from "test/storybookTestUtils";
import { mockStore } from "test/mocks/store/MockStore";
import { mockServices } from "test/mocks/services/MockServices";
import ImportCollectionFromCsv from "components/pages/database/tasks/importData/importFromCsv/ImportCollectionFromCsv";

interface ImportCollectionFromCsvStoryArgs {
    isSharded: boolean;
    hasLongValues: boolean;
    hasValidationErrors: boolean;
}

const LONG_FILE_NAME =
    "northwind-orders-export-from-the-legacy-erp-system-including-all-historical-records-since-2015-final-v2.csv";

const LONG_COLLECTION_NAME = "NorthwindOrdersImportedFromTheLegacyErpSystemIncludingAllHistoricalRecordsSince2015";

function init({ isSharded }: ImportCollectionFromCsvStoryArgs) {
    const { accessManager, databases } = mockStore;
    const { tasksService } = mockServices;

    const db = isSharded
        ? databases.withActiveDatabase_Sharded()
        : databases.withActiveDatabase_NonSharded_SingleNode();

    accessManager.with_databaseAccess({ [db.name]: "DatabaseReadWrite" });
    tasksService.withImportCollectionFromCsv();
}

export default {
    title: "Pages/Tasks/Import Data/Import From CSV",
    decorators: [withStorybookContexts, withBootstrap5, withForceRerender],
    args: {
        isSharded: false,
        hasLongValues: false,
        hasValidationErrors: false,
    },
    render: (args) => {
        init(args);
        return <ImportCollectionFromCsv />;
    },
    play: async ({ canvas, args }) => {
        if (args.hasValidationErrors) {
            await userEvent.click(canvas.getByLabelText("Allow comments"));
            await userEvent.type(canvas.getByRole("textbox", { name: "Comment character" }), ",");
            await userEvent.click(canvas.getByRole("button", { name: /Import collection/ }));
        }
        if (args.hasLongValues) {
            await userEvent.upload(
                canvas.getByTestId("file-input"),
                new File(["Name\nChai"], LONG_FILE_NAME, { type: "text/csv" })
            );
            await userEvent.type(canvas.getByPlaceholderText("e.g. Orders"), LONG_COLLECTION_NAME);
        }
    },
} satisfies Meta<ImportCollectionFromCsvStoryArgs>;

type Story = StoryObj<ImportCollectionFromCsvStoryArgs>;

export const Default: Story = {
    name: "Import From CSV",
};

export const Sharded: Story = {
    args: { isSharded: true },
};

export const LongValues: Story = {
    args: { hasLongValues: true },
};

export const ValidationErrors: Story = {
    args: { hasValidationErrors: true },
};
